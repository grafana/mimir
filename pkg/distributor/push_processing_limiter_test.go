// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-kit/log"
	"github.com/golang/snappy"
	"github.com/grafana/dskit/kv"
	"github.com/grafana/dskit/kv/consul"
	"github.com/grafana/dskit/services"
	"github.com/grafana/dskit/tenant"
	"github.com/grafana/dskit/user"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/mock"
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
			slot, err := l.acquire(t.Context())
			require.NoError(t, err)

			var order []int
			for i := range 3 {
				go func() {
					slot, err := l.acquire(t.Context())
					require.NoError(t, err)
					order = append(order, i)
					slot.release()
				}()
				synctest.Wait()
			}
			require.Empty(t, order)

			slot.release()
			synctest.Wait()
			require.Equal(t, []int{0, 1, 2}, order)
			require.Empty(t, l.slots)
		})
	})

	t.Run("a request that waits too long is rejected", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			l := newLimiter(reg)
			slot, err := l.acquire(t.Context())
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
			slot.release()
			_, err = l.acquire(t.Context())
			require.NoError(t, err)
		})
	})

	t.Run("releasing more than once frees a single slot", func(t *testing.T) {
		l := newLimiter(nil)
		slot, err := l.acquire(t.Context())
		require.NoError(t, err)
		slot.release()

		_, err = l.acquire(t.Context())
		require.NoError(t, err)
		slot.release()
		require.Len(t, l.slots, 1)
	})

	t.Run("a canceled request is not processed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			l := newLimiter(nil)
			ctx, cancel := context.WithCancel(t.Context())
			slot, err := l.acquire(ctx)
			require.NoError(t, err)

			time.AfterFunc(time.Millisecond, cancel)
			_, err = l.acquire(ctx)
			require.ErrorIs(t, err, context.Canceled)

			slot.release()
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

func TestPushProcessingSlot_WaitForNetwork(t *testing.T) {
	errCall := errors.New("call failed")
	newSlot := func(t *testing.T) *pushProcessingSlot {
		slot, err := newPushProcessingLimiter(PushProcessingLimitConfig{Enabled: true, MaxConcurrency: 1, MaxWait: time.Second}, nil).acquire(t.Context())
		require.NoError(t, err)
		return slot
	}

	t.Run("the slot is free during the call, and the request then waits for it without a time limit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			slot := newSlot(t)
			var other *pushProcessingSlot
			done := make(chan error, 1)
			go func() {
				done <- slot.waitForNetwork(t.Context(), func() (err error) {
					other, err = slot.limiter.acquire(t.Context())
					return err
				})
			}()

			time.Sleep(time.Minute)
			require.Empty(t, done)
			require.EqualValues(t, 1, slot.limiter.waiting.Load())

			other.release()
			require.NoError(t, <-done)
			require.Zero(t, slot.limiter.waiting.Load())
			require.Len(t, slot.limiter.slots, 1)

			slot.release()
			require.Empty(t, slot.limiter.slots)
		})
	})

	t.Run("after the call, the request goes before the ones that haven't started", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			slot := newSlot(t)
			l := slot.limiter

			var (
				order []string
				other *pushProcessingSlot
			)
			go func() {
				require.NoError(t, slot.waitForNetwork(t.Context(), func() (err error) {
					other, err = l.acquire(t.Context())
					require.NoError(t, err)

					// This request is in the queue before the call ends.
					go func() {
						slot, err := l.acquire(t.Context())
						require.NoError(t, err)
						order = append(order, "new")
						slot.release()
					}()
					time.Sleep(time.Millisecond)
					return nil
				}))
				order = append(order, "resumed")
				slot.release()
			}()
			time.Sleep(10 * time.Millisecond)
			require.Empty(t, order)

			other.release()
			synctest.Wait()
			require.Equal(t, []string{"resumed", "new"}, order)
			require.Empty(t, l.slots)
		})
	})

	t.Run("the request doesn't wait for a slot after a failed call", func(t *testing.T) {
		slot := newSlot(t)
		require.ErrorIs(t, slot.waitForNetwork(t.Context(), func() error { return errCall }), errCall)
		require.Empty(t, slot.limiter.slots)

		slot.release()
		require.Empty(t, slot.limiter.slots)
	})

	t.Run("the request stops waiting for a slot when it's canceled", func(t *testing.T) {
		slot := newSlot(t)
		ctx, cancel := context.WithCancel(t.Context())
		require.ErrorIs(t, slot.waitForNetwork(ctx, func() error {
			_, err := slot.limiter.acquire(t.Context())
			cancel()
			return err
		}), context.Canceled)

		// The slot now belongs to the other request.
		slot.release()
		require.Len(t, slot.limiter.slots, 1)
	})

	t.Run("a split request frees the slot while none of its parts is processed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			slot := newSlot(t)
			slot.split(3)
			slot.partDone()

			var (
				calls = []chan struct{}{make(chan struct{}), make(chan struct{})}
				done  = make(chan error, len(calls))
			)
			for i, call := range calls {
				require.Len(t, slot.limiter.slots, 1, "part %d is still processed", i)
				go func() {
					done <- slot.waitForNetwork(t.Context(), func() error { <-call; return nil })
				}()
				synctest.Wait()
			}
			require.Empty(t, slot.limiter.slots)

			for _, call := range calls {
				close(call)
				require.NoError(t, <-done)
				require.Len(t, slot.limiter.slots, 1)
			}

			slot.partDone()
			require.Len(t, slot.limiter.slots, 1)
			slot.partDone()
			require.Empty(t, slot.limiter.slots)
		})
	})

	t.Run("a request without a slot only makes the call", func(t *testing.T) {
		require.Nil(t, pushProcessingSlotFromContext(t.Context()))
		require.ErrorIs(t, pushProcessingSlotFromContext(t.Context()).waitForNetwork(t.Context(), func() error { return errCall }), errCall)
	})
}

func TestDistributor_PushProcessingLimitDoesNotCoverUsageTrackerCalls(t *testing.T) {
	const numCompartments = 3
	router := compartmentsTestRouter(numCompartments)
	metrics := []string{"metric_a", "metric_d"}
	require.NotEqual(t, router.CompartmentForMetric("slow", metrics[0]), router.CompartmentForMetric("slow", metrics[1]))

	for name, prepareDistributor := range map[string]func(t *testing.T) *Distributor{
		"without compartments": func(t *testing.T) *Distributor {
			ds, _, _, _ := prepare(t, prepConfig{numDistributors: 1, ingestStorageEnabled: true, ingestStoragePartitions: 1, limits: prepareDefaultLimits()})
			return ds[0]
		},
		"with a request that is split by read compartment": func(t *testing.T) *Distributor {
			d, _, _ := prepareCompartmentsTestDistributor(t, numCompartments)
			return d
		},
	} {
		t.Run(name, func(t *testing.T) {
			d := prepareDistributor(t)
			d.pushProcessingLimiter = newPushProcessingLimiter(PushProcessingLimitConfig{Enabled: true, MaxConcurrency: 1, MaxWait: 5 * time.Second}, nil)

			expectedCalls := 1
			if d.cfg.Compartments.Enabled {
				expectedCalls = 2
			}
			calls, finishCalls := make(chan struct{}, 10), make(chan struct{})
			isSlow := func(userID string) bool { return tenant.TrimMetadata(userID) == "slow" }
			usageTracker := &usageTrackerClientMock{}
			usageTracker.On("CanTrackAsync", mock.MatchedBy(isSlow)).Return(false)
			usageTracker.On("CanTrackAsync", mock.Anything).Return(true)
			usageTracker.On("TrackSeriesAsync", mock.Anything, mock.Anything, mock.Anything).Return(nil)
			usageTracker.On("TrackSeries", mock.Anything, mock.MatchedBy(isSlow), mock.Anything).Run(func(mock.Arguments) {
				calls <- struct{}{}
				<-finishCalls
			}).Return([]uint64(nil), nil)
			d.usageTrackerClient = usageTracker

			push := func(userID string) error {
				_, err := d.Push(user.InjectOrgID(t.Context(), userID), &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
					makeTimeseries([]string{model.MetricNameLabel, metrics[0]}, makeSamples(time.Now().UnixMilli(), 1), nil, nil),
					makeTimeseries([]string{model.MetricNameLabel, metrics[1]}, makeSamples(time.Now().UnixMilli(), 2), nil, nil),
				}})
				return err
			}

			slow := make(chan error, 1)
			go func() { slow <- push("slow") }()
			for range expectedCalls {
				<-calls
			}

			// The slow calls don't hold the only slot.
			require.NoError(t, push("other"))
			require.Empty(t, slow)

			close(finishCalls)
			require.NoError(t, <-slow)
			require.Empty(t, d.pushProcessingLimiter.slots)
		})
	}
}

type blockingCASClient struct {
	kv.Client
	started, finish chan struct{}
}

func (c blockingCASClient) CAS(ctx context.Context, key string, f func(in any) (out any, retry bool, err error)) error {
	close(c.started)
	<-c.finish
	return c.Client.CAS(ctx, key, f)
}

func TestHATracker_NewClusterDoesNotHoldPushProcessingSlot(t *testing.T) {
	kvStore, closer := consul.NewInMemoryClient(GetReplicaDescCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { require.NoError(t, closer.Close()) })
	client := blockingCASClient{Client: kvStore, started: make(chan struct{}), finish: make(chan struct{})}
	tracker, err := newHaTracker(HATrackerConfig{EnableHATracker: true, KVStore: kv.Config{Mock: client}},
		trackerLimits{maxClusters: 1, updateTimeout: time.Second, failoverTimeout: time.Second}, nil, log.NewNopLogger())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(t.Context(), tracker))
	t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), tracker)) })

	slot, err := newPushProcessingLimiter(PushProcessingLimitConfig{Enabled: true, MaxConcurrency: 1}, nil).acquire(t.Context())
	require.NoError(t, err)
	ctx := context.WithValue(t.Context(), requestStateKey, &requestState{pushProcessingSlot: slot})

	done := make(chan error, 1)
	go func() { done <- tracker.checkReplica(ctx, "user", "cluster", "replica", time.Now(), time.Now()) }()
	<-client.started
	require.Empty(t, slot.limiter.slots)

	close(client.finish)
	require.NoError(t, <-done)
	require.Len(t, slot.limiter.slots, 1)
}

func TestDistributor_PushProcessingLimitDoesNotCoverSlowUploads(t *testing.T) {
	ds, _, _, _ := prepare(t, prepConfig{
		numDistributors:         1,
		ingestStorageEnabled:    true,
		ingestStoragePartitions: 1,
		limits:                  prepareDefaultLimits(),
		configure: func(cfg *Config) {
			cfg.PushProcessingLimit = PushProcessingLimitConfig{Enabled: true, MaxConcurrency: 1, MaxWait: 5 * time.Second}
		},
	})
	d := ds[0]
	handler := Handler(1<<20, nil, nil, false, false, d.limits, RetryConfig{}, d.PushWithMiddlewares, newPushMetrics(prometheus.NewRegistry()), log.NewNopLogger())
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r.WithContext(user.InjectOrgID(r.Context(), "user")))
	}))
	t.Cleanup(server.Close)

	protobuf, err := mockWriteRequest([]mimirpb.LabelAdapter{{Name: "__name__", Value: "test"}}, 1, time.Now().UnixMilli()).Marshal()
	require.NoError(t, err)
	body := snappy.Encode(nil, protobuf)
	push := func(body io.Reader) (int, error) {
		res, err := http.Post(server.URL, "application/x-protobuf", body)
		if err != nil {
			return 0, err
		}
		return res.StatusCode, res.Body.Close()
	}

	upload, rest := io.Pipe()
	type result struct {
		status int
		err    error
	}
	slow := make(chan result, 1)
	go func() {
		status, err := push(upload)
		slow <- result{status, err}
	}()
	_, err = rest.Write(body[:1])
	require.NoError(t, err)
	require.Eventually(t, func() bool { return d.inflightPushRequests.Load() == 1 }, 5*time.Second, time.Millisecond)

	// The slow upload doesn't hold the only slot.
	status, err := push(bytes.NewReader(body))
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, status)
	require.Empty(t, slow)

	_, err = rest.Write(body[1:])
	require.NoError(t, err)
	require.NoError(t, rest.Close())
	require.Equal(t, result{status: http.StatusOK}, <-slow)
	require.Empty(t, d.pushProcessingLimiter.slots)
}
