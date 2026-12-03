// SPDX-License-Identifier: AGPL-3.0-only

// Supervisor runs a Mimir process as its child, and restarts it when the driver asks, so that the
// driver can make an ingester replay its WAL at any time. It is the container's main process.
//
// POST /restart?signal=KILL|TERM signals the child and starts it again once it exits. A child
// that exits without being asked to is started again too, and reported if it crashed. SIGTERM and
// SIGINT are passed on to the child, and the supervisor exits once the child does, so the
// container stops cleanly when Antithesis or Docker stops it.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
)

type supervisor struct {
	args []string

	mu        sync.Mutex
	cmd       *exec.Cmd
	exited    chan struct{}
	requested bool // The current child was asked to exit, by /restart or a signal.
	stopping  bool // The supervisor is exiting.
	restarts  int
	started   time.Time
}

func main() {
	args := os.Args[1:]
	if len(args) > 0 && args[0] == "--" {
		args = args[1:]
	}
	if len(args) == 0 {
		log.Fatal("usage: supervisor [--] command [args...]")
	}
	listen := os.Getenv("SUPERVISOR_LISTEN_ADDRESS")
	if listen == "" {
		listen = ":9999"
	}

	s := &supervisor{args: args}
	if err := s.start(); err != nil {
		log.Fatalf("supervisor: start %v: %v", args, err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /restart", s.handleRestart)
	mux.HandleFunc("GET /status", s.handleStatus)
	server := &http.Server{Addr: listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("supervisor: listen on %s: %v", listen, err)
		}
	}()

	signals := make(chan os.Signal, 2)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		sig := <-signals
		s.mu.Lock()
		s.stopping = true
		exiting := s.requested
		s.mu.Unlock()
		if exiting {
			// Mimir handles only the first SIGTERM: another one would kill it during its graceful shutdown.
			log.Printf("supervisor: received %s, waiting for the child that is already exiting", sig)
			return
		}
		log.Printf("supervisor: received %s, stopping the child", sig)
		s.signal(sig.(syscall.Signal))
	}()

	code := s.run()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = server.Shutdown(ctx)
	os.Exit(code)
}

var errStopping = errors.New("stopping")

// start starts a child, unless the supervisor is stopping. The check and the start are atomic with
// the signal handler's, so that a child started concurrently with SIGTERM gets the signal.
func (s *supervisor) start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return errStopping
	}
	cmd := exec.Command(s.args[0], s.args[1:]...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	s.cmd = cmd
	s.exited = make(chan struct{})
	s.requested = false
	s.started = time.Now()
	log.Printf("supervisor: started %s, pid %d", s.args[0], cmd.Process.Pid)
	return nil
}

// run waits for each child and restarts it, until the supervisor is told to stop. It returns the
// exit code of the supervisor: 0 once it stopped, unless the last child crashed.
func (s *supervisor) run() int {
	for {
		s.mu.Lock()
		cmd, exited := s.cmd, s.exited
		s.mu.Unlock()

		err := cmd.Wait()
		close(exited)
		code := cmd.ProcessState.ExitCode()
		if status, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); ok && status.Signaled() {
			code = 128 + int(status.Signal())
		}

		s.mu.Lock()
		requested, stopping, uptime := s.requested, s.stopping, time.Since(s.started)
		s.mu.Unlock()
		log.Printf("supervisor: child pid %d exited after %s: %v (requested: %t)", cmd.Process.Pid, uptime.Round(time.Millisecond), err, requested)

		// Mimir exits with status 1 when it fails to start, for example while Kafka is down, and
		// expects to be restarted. Go exits with status 2 on a panic or a fatal runtime error.
		if code == 2 {
			assert.Unreachable("Mimir crashed with a Go panic or fatal error", map[string]any{
				"host":     hostname(),
				"error":    fmt.Sprint(err),
				"uptime_s": uptime.Seconds(),
			})
			if stopping {
				return code
			}
		}
		if stopping {
			return 0
		}
		if !requested {
			// Don't spin if the process can't start.
			time.Sleep(time.Second)
		}

		for {
			err := s.start()
			if errors.Is(err, errStopping) {
				return 0
			}
			if err != nil {
				log.Printf("supervisor: restart failed: %v", err)
				time.Sleep(time.Second)
				continue
			}
			break
		}
		s.mu.Lock()
		s.restarts++
		s.mu.Unlock()
	}
}

func (s *supervisor) signal(sig syscall.Signal) {
	s.mu.Lock()
	cmd := s.cmd
	s.requested = true
	s.mu.Unlock()
	if err := cmd.Process.Signal(sig); err != nil {
		log.Printf("supervisor: signal %s to pid %d: %v", sig, cmd.Process.Pid, err)
	}
}

func (s *supervisor) handleRestart(w http.ResponseWriter, r *http.Request) {
	var sig syscall.Signal
	switch r.URL.Query().Get("signal") {
	case "KILL":
		sig = syscall.SIGKILL
	case "TERM", "":
		sig = syscall.SIGTERM
	default:
		http.Error(w, "signal must be KILL or TERM", http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		http.Error(w, "stopping", http.StatusServiceUnavailable)
		return
	}
	if s.requested {
		// The child is already exiting. A KILL still applies, to cut a slow graceful shutdown short.
		if sig != syscall.SIGKILL {
			s.mu.Unlock()
			http.Error(w, "already restarting", http.StatusConflict)
			return
		}
	}
	pid := s.cmd.Process.Pid
	s.mu.Unlock()

	log.Printf("supervisor: restart requested with %s for pid %d", sig, pid)
	s.signal(sig)
	w.WriteHeader(http.StatusAccepted)
	_, _ = fmt.Fprintf(w, "signalled pid %d with %s\n", pid, sig)
}

func (s *supervisor) handleStatus(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	status := map[string]any{
		"pid":        s.cmd.Process.Pid,
		"restarts":   s.restarts,
		"restarting": s.requested,
		"uptime_s":   time.Since(s.started).Seconds(),
	}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(status)
}

func hostname() string {
	h, _ := os.Hostname()
	return h
}
