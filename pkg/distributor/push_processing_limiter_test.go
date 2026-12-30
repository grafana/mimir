// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"context"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/util/testkafka"
)

func TestPushProcessingLimitConfig_Validate(t *testing.T) {
	require.NoError(t, (&PushProcessingLimitConfig{}).Validate())
	require.NoError(t, (&PushProcessingLimitConfig{Enabled: true, MaxConcurrency: 1, MaxWait: time.Second}).Validate())
	require.ErrorIs(t, (&PushProcessingLimitConfig{MaxConcurrency: -1}).Validate(), errInvalidPushProcessingLimit)
	require.ErrorIs(t, (&PushProcessingLimitConfig{MaxWait: -1}).Validate(), errInvalidPushProcessingLimit)
}

func TestPushProcessingLimiter_Concurrency(t *testing.T) {
	require.Nil(t, newPushProcessingLimiter(PushProcessingLimitConfig{MaxConcurrency: 1}, nil))
	require.Equal(t, runtime.GOMAXPROCS(0), cap(newPushProcessingLimiter(PushProcessingLimitConfig{Enabled: true}, nil).slots))
	require.Equal(t, 3, cap(newPushProcessingLimiter(PushProcessingLimitConfig{Enabled: true, MaxConcurrency: 3}, nil).slots))
}

func TestPushProcessingLimiter_Acquire(t *testing.T) {
	newLimiter := func(reg prometheus.Registerer) *pushProcessingLimiter {
		return newPushProcessingLimiter(PushProcessingLimitConfig{Enabled: true, MaxConcurrency: 1, MaxWait: time.Second}, reg)
	}

	t.Run("requests get their turn in order of arrival", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			l := newLimiter(nil)
			release, err := l.acquire(t.Context())
			require.NoError(t, err)

			var order []int
			for i := range 3 {
				go func() {
					release, err := l.acquire(t.Context())
					require.NoError(t, err)
					order = append(order, i)
					release()
				}()
				synctest.Wait()
			}
			require.Empty(t, order)

			release()
			synctest.Wait()
			require.Equal(t, []int{0, 1, 2}, order)
			require.Empty(t, l.slots)
		})
	})

	t.Run("a request that waits too long is rejected", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			l := newLimiter(reg)
			release, err := l.acquire(t.Context())
			require.NoError(t, err)

			done := make(chan error, 1)
			go func() {
				_, err := l.acquire(t.Context())
				done <- err
			}()
			time.Sleep(time.Second - 1)
			synctest.Wait()
			require.Empty(t, done)
			require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
				# HELP cortex_distributor_instance_limits Instance limits used by this distributor.
				# TYPE cortex_distributor_instance_limits gauge
				cortex_distributor_instance_limits{limit="max_push_processing_concurrency"} 1
				# HELP cortex_distributor_push_processing_requests Current number of write requests being decoded and processed.
				# TYPE cortex_distributor_push_processing_requests gauge
				cortex_distributor_push_processing_requests 1
				# HELP cortex_distributor_push_processing_waiting_requests Current number of write requests waiting for their turn to be processed.
				# TYPE cortex_distributor_push_processing_waiting_requests gauge
				cortex_distributor_push_processing_waiting_requests 1
			`), "cortex_distributor_instance_limits", "cortex_distributor_push_processing_requests", "cortex_distributor_push_processing_waiting_requests"))

			err = <-done
			require.ErrorIs(t, err, errPushProcessingMaxWaitReached)
			require.Equal(t, http.StatusServiceUnavailable, toHTTPStatus(err))
			require.Zero(t, l.waiting.Load())

			// The rejected request didn't take the turn of the next one.
			release()
			_, err = l.acquire(t.Context())
			require.NoError(t, err)
		})
	})

	t.Run("releasing more than once frees a single slot", func(t *testing.T) {
		l := newLimiter(nil)
		release, err := l.acquire(t.Context())
		require.NoError(t, err)
		release()

		_, err = l.acquire(t.Context())
		require.NoError(t, err)
		release()
		require.Len(t, l.slots, 1)
	})

	t.Run("a canceled request is not processed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			l := newLimiter(nil)
			ctx, cancel := context.WithCancel(t.Context())
			release, err := l.acquire(ctx)
			require.NoError(t, err)

			time.AfterFunc(time.Millisecond, cancel)
			_, err = l.acquire(ctx)
			require.ErrorIs(t, err, context.Canceled)

			release()
			_, err = l.acquire(ctx)
			require.ErrorIs(t, err, context.Canceled)
			require.Empty(t, l.slots)
		})
	})
}

func TestDistributor_PushProcessingLimit(t *testing.T) {
	cluster, _ := testkafka.CreateCluster(t, 1, kafkaTopic)
	allowProduce := make(chan struct{})
	unblockProduce := sync.OnceFunc(func() { close(allowProduce) })
	t.Cleanup(unblockProduce)
	cluster.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		<-allowProduce
		return nil, nil, false
	})

	var (
		processing      = make(chan struct{}, 10)
		allowProcessing = make(chan struct{})
	)
	ds, _, regs, _ := prepare(t, prepConfig{
		numDistributors:         1,
		ingestStorageEnabled:    true,
		ingestStoragePartitions: 1,
		ingestStorageKafka:      cluster,
		limits:                  prepareDefaultLimits(),
		configure: func(cfg *Config) {
			cfg.RemoteTimeout = 10 * time.Second
			cfg.PushProcessingLimit = PushProcessingLimitConfig{Enabled: true, MaxConcurrency: 1, MaxWait: 100 * time.Millisecond}
			cfg.PushWrappers = append(cfg.PushWrappers, func(next PushFunc) PushFunc {
				return func(ctx context.Context, req *Request) error {
					processing <- struct{}{}
					<-allowProcessing
					return next(ctx, req)
				}
			})
		},
	})
	d := ds[0]
	ctx := user.InjectOrgID(t.Context(), "user")

	push := func() (decoded *bool, done chan error) {
		decoded, done = new(bool), make(chan error, 1)
		req := newRequest(func() (*mimirpb.WriteRequest, func(), int, error) {
			*decoded = true
			body := mockWriteRequest([]mimirpb.LabelAdapter{{Name: "__name__", Value: "test"}}, 1, time.Now().UnixMilli())
			return body, func() { mimirpb.ReuseSlice(body.Timeseries) }, body.Size(), nil
		})
		go func() { done <- d.PushWithMiddlewares(ctx, req) }()
		return decoded, done
	}

	_, first := push()
	<-processing

	// While the first request is processed, the second one is rejected without having been decoded.
	decoded, second := push()
	require.ErrorIs(t, <-second, errPushProcessingMaxWaitReached)
	require.False(t, *decoded)
	require.NoError(t, testutil.GatherAndCompare(regs[0], strings.NewReader(`
		# HELP cortex_distributor_instance_rejected_requests_total Requests discarded for hitting per-instance limits
		# TYPE cortex_distributor_instance_rejected_requests_total counter
		cortex_distributor_instance_rejected_requests_total{reason="distributor_max_inflight_push_requests"} 0
		cortex_distributor_instance_rejected_requests_total{reason="distributor_max_inflight_push_requests_bytes"} 0
		cortex_distributor_instance_rejected_requests_total{reason="distributor_max_ingestion_rate"} 0
		cortex_distributor_instance_rejected_requests_total{reason="distributor_max_push_processing_wait"} 1
		# HELP cortex_discarded_requests_total The total number of requests that were discarded due to rate limiting.
		# TYPE cortex_discarded_requests_total counter
		cortex_discarded_requests_total{reason="distributor_max_push_processing_wait",user="user"} 1
	`), "cortex_distributor_instance_rejected_requests_total", "cortex_discarded_requests_total"))
	d.cleanupInactiveUser("user")
	require.Zero(t, testutil.CollectAndCount(d.discardedRequestsPushProcessingWait))

	// Once the first request only waits for Kafka, the next one is processed.
	close(allowProcessing)
	_, third := push()
	select {
	case <-processing:
	case <-time.After(5 * time.Second):
		t.Fatal("the request waiting for Kafka still counts towards the limit")
	}
	require.Empty(t, first)

	unblockProduce()
	require.NoError(t, <-first)
	require.NoError(t, <-third)
	require.Empty(t, d.pushProcessingLimiter.slots)
	require.Zero(t, d.inflightPushRequests.Load())
}

func TestDistributor_PushProcessingLimitIsReleasedOnFailure(t *testing.T) {
	ds, _, _, _ := prepare(t, prepConfig{
		numDistributors:         1,
		ingestStorageEnabled:    true,
		ingestStoragePartitions: 1,
		limits:                  prepareDefaultLimits(),
		configure: func(cfg *Config) {
			cfg.PushProcessingLimit = PushProcessingLimitConfig{Enabled: true, MaxConcurrency: 1}
		},
	})
	ctx := user.InjectOrgID(t.Context(), "user")

	for range 3 {
		err := ds[0].PushWithMiddlewares(ctx, newRequest(func() (*mimirpb.WriteRequest, func(), int, error) {
			return nil, nil, 0, context.DeadlineExceeded
		}))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Empty(t, ds[0].pushProcessingLimiter.slots)
	}
}

func TestDistributor_PushProcessingLimitRequiresIngestStorageOnly(t *testing.T) {
	for name, tc := range map[string]struct {
		ingestStorage, sendToIngesters, expected bool
	}{
		"ingesters only":               {expected: false},
		"ingest storage only":          {ingestStorage: true, expected: true},
		"ingesters and ingest storage": {ingestStorage: true, sendToIngesters: true, expected: false},
	} {
		t.Run(name, func(t *testing.T) {
			ds, _, _, _ := prepare(t, prepConfig{
				numDistributors:         1,
				numIngesters:            1,
				happyIngesters:          1,
				replicationFactor:       1,
				ingestStorageEnabled:    tc.ingestStorage,
				ingestStoragePartitions: 1,
				limits:                  prepareDefaultLimits(),
				configure: func(cfg *Config) {
					cfg.PushProcessingLimit.Enabled = true
					cfg.IngestStorageConfig.Migration.DistributorSendToIngestersEnabled = tc.sendToIngesters
				},
			})
			require.Equal(t, tc.expected, ds[0].pushProcessingLimiter != nil)
		})
	}
}
