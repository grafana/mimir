// SPDX-License-Identifier: AGPL-3.0-only

// The driver of the ingester-wal-replay workload. See antithesis/README.md.
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/antithesishq/antithesis-sdk-go/lifecycle"
	"hegel.dev/go/hegel"
)

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func envInt(name string, def int) int {
	v, err := strconv.Atoi(env(name, strconv.Itoa(def)))
	if err != nil {
		log.Fatalf("%s: %v", name, err)
	}
	return v
}

// waitFor retries check until it succeeds, logging why it fails whenever that changes.
func waitFor(what string, check func() error) {
	last := ""
	for {
		err := check()
		if err == nil {
			log.Printf("startup: %s", what)
			return
		}
		if msg := err.Error(); msg != last {
			log.Printf("startup: waiting until %s: %s", what, msg)
			last = msg
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds | log.LUTC)

	c := &cluster{
		distributor:    env("DISTRIBUTOR_URL", "http://distributor:8080"),
		ingesters:      strings.Split(env("INGESTERS", "ingester-zone-a-0,ingester-zone-a-1,ingester-zone-a-2"), ","),
		ingesterPort:   envInt("INGESTER_HTTP_PORT", 8080),
		supervisorPort: envInt("SUPERVISOR_PORT", 9999),
		client:         &http.Client{Timeout: 10 * time.Second},
	}
	tenants := strings.Split(env("TENANTS", "tenant-0,tenant-1,tenant-2,tenant-3,tenant-4"), ",")
	ctx := context.Background()

	waitFor("the distributor is ready", func() error { return c.distributorReady(ctx) })
	for _, host := range c.ingesters {
		waitFor("the supervisor of "+host+" is up", func() error { return c.supervisorUp(ctx, host) })
		waitFor(host+" is ready", func() error { return c.ingesterReady(ctx, host) })
	}
	waitFor("the distributor accepts a push", func() error {
		now := time.Now().UnixMilli()
		req := writeRequest{series: []timeSeries{{
			labels:  []label{{"__name__", "walrp_setup"}},
			samples: []sample{{1, now}},
		}}}
		pushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		status, msg, err := push(pushCtx, c.client, c.pushURL(), tenants[0], req)
		if err != nil {
			return err
		}
		if status/100 != 2 {
			return &pushError{msg}
		}
		return nil
	})

	lifecycle.SetupComplete(map[string]any{"ingesters": c.ingesters, "tenants": tenants})
	log.Printf("startup: setup complete, waiting for /workload-active")
	for {
		if _, err := os.Stat("/workload-active"); err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	assert.Reachable("the workload starts", nil)
	log.Printf("startup: the workload starts")

	m := newMachine(c, tenants, os.Getenv("EVENTUALLY_DISABLED") == "")
	if after := envInt("EVENTUALLY_AFTER_SECONDS", 0); after > 0 {
		go func() {
			time.Sleep(time.Duration(after) * time.Second)
			m.eventually()
		}()
	}

	// The engine's memory grows with each step of a test case, so each test case runs a bounded
	// number of steps, and Workload starts the next one on the same machine, without end.
	hegel.Workload(func(tc hegel.TestCase) {
		hegel.RunStateful(tc, m,
			hegel.WithBoundedConcurrency(4),
			hegel.WithStatefulStepCount(1000),
		)
	},
		hegel.WithPhases(hegel.PhaseGenerate),
		hegel.SuppressHealthCheck(hegel.AllHealthChecks()...),
	)
}

type pushError struct{ msg string }

func (e *pushError) Error() string { return e.msg }
