// SPDX-License-Identifier: AGPL-3.0-only

package transport

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/services"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/util/limiter"
)

func TestMemoryLimitedHandler_HeapPressure(t *testing.T) {
	for _, scenario := range []string{"staggered", "burst", "growth"} {
		for _, enabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/limited=%t", scenario, enabled), func(t *testing.T) {
				// Each process has its own heap and GC, so other tests cannot change admission decisions.
				cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMemoryLimitedHandler_ReplayProcess$", "-test.v")
				cmd.Env = append(os.Environ(),
					"MIMIR_MEMORY_REPLAY_SCENARIO="+scenario,
					"MIMIR_MEMORY_REPLAY_ENABLED="+strconv.FormatBool(enabled),
					"MIMIR_MEMORY_REPLAY_MIB=8")
				output, err := cmd.CombinedOutput()
				require.NoError(t, err, "%s", output)
				t.Log(string(output))
			})
		}
	}
}

// TestMemoryLimitedHandler_ReplayProcess also runs directly inside a memory-capped container.
// The allocations model retained results and intermediate state, not the cost of a particular PromQL expression.
func TestMemoryLimitedHandler_ReplayProcess(t *testing.T) {
	scenario := os.Getenv("MIMIR_MEMORY_REPLAY_SCENARIO")
	if scenario == "" {
		t.Skip("run through TestMemoryLimitedHandler_HeapPressure, or set MIMIR_MEMORY_REPLAY_SCENARIO")
	}
	require.Contains(t, []string{"staggered", "burst", "growth"}, scenario)
	enabled, err := strconv.ParseBool(os.Getenv("MIMIR_MEMORY_REPLAY_ENABLED"))
	require.NoError(t, err)
	allocationMiB, err := strconv.Atoi(os.Getenv("MIMIR_MEMORY_REPLAY_MIB"))
	require.NoError(t, err)
	require.Positive(t, allocationMiB)
	allocationBytes := allocationMiB * 1024 * 1024
	const requests = 8

	heap := func() uint64 {
		samples := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
		metrics.Read(samples)
		return samples[0].Value.Uint64()
	}

	runtime.GC()
	baseline := heap()
	threshold := baseline + uint64(allocationBytes*3/2)
	reg := prometheus.NewPedanticRegistry()
	lim := limiter.NewUtilizationBasedLimiter(0, threshold, false, log.NewNopLogger(), reg)
	require.NoError(t, services.StartAndAwaitRunning(t.Context(), lim))
	t.Cleanup(func() {
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), lim))
	})

	release := make(chan struct{})
	var releaseOnce sync.Once
	finish := func() { releaseOnce.Do(func() { close(release) }) }
	defer finish()
	entered := make(chan struct{}, requests)
	allocated := make(chan struct{}, requests)
	allocate := make(chan struct{})
	if scenario != "burst" {
		close(allocate)
	}

	rt := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		entered <- struct{}{}
		select {
		case <-allocate:
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}

		count := 1
		if scenario == "growth" {
			count = requests
		}
		buffers := make([][]byte, 0, count)
		for range count {
			buffer := make([]byte, allocationBytes)
			for i := 0; i < len(buffer); i += 4096 {
				buffer[i] = 1
			}
			buffers = append(buffers, buffer)
			if scenario == "growth" {
				time.Sleep(1100 * time.Millisecond)
			}
		}
		allocated <- struct{}{}
		select {
		case <-release:
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
		runtime.KeepAlive(buffers)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	})

	handler := NewHandler(HandlerConfig{}, rt, log.NewNopLogger(), reg)
	var h http.Handler = handler
	if enabled {
		h = NewMemoryLimitMiddleware(lim, reg).Wrap(h)
	}
	server := httptest.NewServer(h)
	defer server.Close()
	defer handler.Stop()
	defer finish()
	client := server.Client()
	client.Timeout = 30 * time.Second
	responses := make(chan int, requests+1)
	errors := make(chan error, requests+1)
	launch := func() {
		go func() {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/api/v1/query?query=synthetic", nil)
			if err != nil {
				errors <- err
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				errors <- err
				return
			}
			_, err = io.Copy(io.Discard, resp.Body)
			closeErr := resp.Body.Close()
			if err != nil {
				errors <- err
				return
			}
			if closeErr != nil {
				errors <- closeErr
				return
			}
			responses <- resp.StatusCode
		}()
	}
	waitAllocated := func() {
		select {
		case <-allocated:
		case err := <-errors:
			t.Fatal(err)
		case <-time.After(20 * time.Second):
			t.Fatal("request did not allocate its result")
		}
	}
	waitResponse := func() int {
		select {
		case code := <-responses:
			return code
		case err := <-errors:
			t.Fatal(err)
		case <-time.After(20 * time.Second):
			t.Fatal("request did not finish")
		}
		return 0
	}

	accepted, rejected := 0, 0
	start := time.Now()
	switch scenario {
	case "staggered":
		for range requests {
			launch()
			if enabled && accepted >= 2 {
				require.Equal(t, http.StatusTooManyRequests, waitResponse())
				rejected++
			} else {
				waitAllocated()
				accepted++
				if accepted == 2 {
					require.Eventually(t, func() bool { return lim.LimitingReason() == "memory" }, 5*time.Second, 10*time.Millisecond)
				}
			}
		}
	case "burst":
		for range requests {
			launch()
		}
		for range requests {
			select {
			case <-entered:
			case <-time.After(10 * time.Second):
				t.Fatal("burst was not admitted before allocating")
			}
		}
		close(allocate)
		for range requests {
			waitAllocated()
		}
		accepted = requests
	case "growth":
		launch()
		waitAllocated()
		accepted = 1
	}

	retainedHeap := heap()
	require.Eventually(t, func() bool { return lim.LimitingReason() == "memory" }, 5*time.Second, 10*time.Millisecond)
	if enabled && scenario != "staggered" {
		launch()
		require.Equal(t, http.StatusTooManyRequests, waitResponse())
		rejected++
	}
	finish()
	for range accepted {
		require.Equal(t, http.StatusOK, waitResponse())
	}

	runtime.GC()
	require.Eventually(t, func() bool {
		runtime.GC()
		return lim.LimitingReason() == ""
	}, 5*time.Second, 50*time.Millisecond)

	if enabled {
		require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(fmt.Sprintf(`
# HELP cortex_query_frontend_memory_rejected_requests_total Number of query API requests rejected because the query-frontend exceeded its memory threshold.
# TYPE cortex_query_frontend_memory_rejected_requests_total counter
cortex_query_frontend_memory_rejected_requests_total %d
`, rejected)), "cortex_query_frontend_memory_rejected_requests_total"))
	}
	result, err := json.Marshal(map[string]any{
		"scenario": scenario, "enabled": enabled, "allocation_bytes": allocationBytes,
		"baseline_heap_bytes": baseline, "threshold_bytes": threshold, "heap_bytes_before_release": retainedHeap,
		"accepted": accepted, "rejected": rejected, "elapsed_seconds": time.Since(start).Seconds(),
	})
	require.NoError(t, err)
	t.Log(string(result))
}
