// SPDX-License-Identifier: AGPL-3.0-only

package commands

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/storage/remote"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadgenCommand_StartWrites(t *testing.T) {
	tests := map[string]struct {
		tenantID         string
		activeSeries     int
		parallelism      int
		batchSize        int
		expectedRequests int
	}{
		"no tenant":                              {activeSeries: 100, parallelism: 5, batchSize: 10, expectedRequests: 10},
		"with tenant":                            {tenantID: "load-generator-1", activeSeries: 100, parallelism: 5, batchSize: 10, expectedRequests: 10},
		"more parallelism than series":           {activeSeries: 5, parallelism: 10, batchSize: 10, expectedRequests: 5},
		"series not divisible by parallelism":    {activeSeries: 10, parallelism: 3, batchSize: 10, expectedRequests: 3},
		"batch size bigger than shard":           {activeSeries: 100, parallelism: 5, batchSize: 1000, expectedRequests: 5},
		"shard size not divisible by batch size": {activeSeries: 100, parallelism: 5, batchSize: 15, expectedRequests: 10},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var (
				mtx      sync.Mutex
				requests int
				samples  = map[string]int{}
			)
			server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				req, err := remote.DecodeWriteRequest(r.Body)
				if !assert.NoError(t, err) {
					return
				}
				assert.Equal(t, tc.tenantID, r.Header.Get(user.OrgIDHeaderName))

				mtx.Lock()
				defer mtx.Unlock()
				requests++
				for _, ts := range req.Timeseries {
					for _, l := range ts.Labels {
						if l.Name == "instance" {
							samples[l.Value] += len(ts.Samples)
						}
					}
				}
			}))
			t.Cleanup(server.Close)

			c := &LoadgenCommand{
				writeURL:       server.URL,
				activeSeries:   tc.activeSeries,
				parallelism:    tc.parallelism,
				batchSize:      tc.batchSize,
				scrapeInterval: time.Hour, // Only the initial scrape runs during the test.
				writeTimeout:   10 * time.Second,
				logger:         log.NewNopLogger(),
			}
			require.NoError(t, c.setup(nil, prometheus.NewRegistry()))
			require.NoError(t, c.startWrites(tc.tenantID))

			require.Eventually(t, func() bool {
				mtx.Lock()
				defer mtx.Unlock()
				return requests >= tc.expectedRequests
			}, 10*time.Second, 10*time.Millisecond)

			mtx.Lock()
			defer mtx.Unlock()
			require.Equal(t, tc.expectedRequests, requests)
			require.Len(t, samples, tc.activeSeries)
			for instance, count := range samples {
				require.Equal(t, 1, count, instance)
			}
		})
	}
}
