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
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/go-kit/log"
	"github.com/golang/snappy"
	"github.com/grafana/dskit/kv"
	"github.com/grafana/dskit/kv/consul"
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

func TestPushProcessingLimitConfig(t *testing.T) {
	for _, cfg := range []PushProcessingLimitConfig{{MaxConcurrency: -1}, {MaxWait: -1}} {
		require.ErrorIs(t, cfg.Validate(), errInvalidPushProcessingLimit)
	}
	require.NoError(t, (&PushProcessingLimitConfig{}).Validate())

	require.Nil(t, newPushProcessingLimiter(PushProcessingLimitConfig{MaxConcurrency: 1}, nil))
	require.Equal(t, runtime.GOMAXPROCS(0), cap(newPushProcessingLimiter(PushProcessingLimitConfig{Enabled: true}, nil).slots))
	require.Equal(t, 3, cap(newPushProcessingLimiter(PushProcessingLimitConfig{Enabled: true, MaxConcurrency: 3}, nil).slots))
}

// newTestPushProcessingSlot returns the only slot of a new limiter, and the context of the request that holds it.
func newTestPushProcessingSlot(t *testing.T, reg prometheus.Registerer) (context.Context, *pushProcessingSlot) {
	l := newPushProcessingLimiter(PushProcessingLimitConfig{Enabled: true, MaxConcurrency: 1, MaxWait: time.Second}, reg)
	require.NoError(t, l.acquire(t.Context(), false))
	slot := &pushProcessingSlot{limiter: l, held: true, parts: 1}
	return context.WithValue(t.Context(), requestStateKey, &requestState{pushProcessingSlot: slot}), slot
}

func TestPushProcessingLimiter(t *testing.T) {
	for name, test := range map[string]func(t *testing.T){
		"requests get a slot in order of arrival, but the ones that resume go first": func(t *testing.T) {
			ctx, slot := newTestPushProcessingSlot(t, nil)
			l := slot.limiter

			var order []string
			finishCall := make(chan struct{})
			go func() {
				require.NoError(t, waitForNetwork(ctx, func() error { <-finishCall; return nil }))
				order = append(order, "resumed")
				slot.addParts(-1)
			}()
			synctest.Wait()

			// The slot is free during the call.
			require.NoError(t, l.acquire(t.Context(), false))
			other := &pushProcessingSlot{limiter: l, held: true, parts: 1}
			for _, name := range []string{"first", "second"} {
				go func() {
					require.NoError(t, l.acquire(t.Context(), false))
					order = append(order, name)
					<-l.slots
				}()
				synctest.Wait()
			}
			close(finishCall)
			synctest.Wait()
			require.EqualValues(t, 3, l.waiting.Load())

			other.addParts(-1)
			synctest.Wait()
			require.Equal(t, []string{"resumed", "first", "second"}, order)
			require.Empty(t, l.slots)
			require.Zero(t, l.waiting.Load())
		},
		"a request that resumes waits without a time limit": func(t *testing.T) {
			ctx, slot := newTestPushProcessingSlot(t, nil)
			require.NoError(t, waitForNetwork(ctx, func() error {
				time.AfterFunc(time.Minute, func() { <-slot.limiter.slots })
				return slot.limiter.acquire(t.Context(), false)
			}))
			require.Len(t, slot.limiter.slots, 1)
		},
		"a request that waits too long is rejected": func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			_, slot := newTestPushProcessingSlot(t, reg)

			done := make(chan error, 1)
			go func() { done <- slot.limiter.acquire(t.Context(), false) }()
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

			err := <-done
			require.ErrorIs(t, err, errPushProcessingMaxWaitReached)
			require.Equal(t, http.StatusServiceUnavailable, toHTTPStatus(err))
			slot.addParts(-1)
			require.Empty(t, slot.limiter.slots)
		},
		"a canceled request doesn't get a slot": func(t *testing.T) {
			ctx, slot := newTestPushProcessingSlot(t, nil)
			ctx, cancel := context.WithCancel(ctx)
			time.AfterFunc(time.Millisecond, cancel)
			require.ErrorIs(t, slot.limiter.acquire(ctx, false), context.Canceled)
			require.ErrorIs(t, waitForNetwork(ctx, func() error { return nil }), context.Canceled)
			slot.addParts(-1)
			require.Empty(t, slot.limiter.slots)
		},
		"a request doesn't wait for a slot after a failed call": func(t *testing.T) {
			errCall := errors.New("call failed")
			ctx, slot := newTestPushProcessingSlot(t, nil)
			require.ErrorIs(t, waitForNetwork(ctx, func() error { return errCall }), errCall)
			slot.addParts(-1)
			require.Empty(t, slot.limiter.slots)
			require.ErrorIs(t, waitForNetwork(t.Context(), func() error { return errCall }), errCall, "without a slot")
		},
		"a split request holds its slot while any of its parts is processed": func(t *testing.T) {
			ctx, slot := newTestPushProcessingSlot(t, nil)
			slot.addParts(1)

			finishCalls := make(chan struct{})
			for range 2 {
				require.Len(t, slot.limiter.slots, 1)
				go func() {
					require.NoError(t, waitForNetwork(ctx, func() error { <-finishCalls; return nil }))
				}()
				synctest.Wait()
			}
			require.Empty(t, slot.limiter.slots)

			close(finishCalls)
			synctest.Wait()
			for range 2 {
				require.Len(t, slot.limiter.slots, 1)
				slot.addParts(-1)
			}
			require.Empty(t, slot.limiter.slots)
		},
	} {
		t.Run(name, func(t *testing.T) { synctest.Test(t, test) })
	}
}

func preparePushProcessingLimitDistributor(t *testing.T, configure func(cfg *prepConfig)) (*Distributor, *prometheus.Registry) {
	cfg := prepConfig{
		numDistributors:         1,
		ingestStorageEnabled:    true,
		ingestStoragePartitions: 1,
		limits:                  prepareDefaultLimits(),
		configure:               func(*Config) {},
	}
	if configure != nil {
		configure(&cfg)
	}
	configureDistributor := cfg.configure
	cfg.configure = func(cfg *Config) {
		cfg.PushProcessingLimit = PushProcessingLimitConfig{Enabled: true, MaxConcurrency: 1, MaxWait: 100 * time.Millisecond}
		configureDistributor(cfg)
	}
	ds, _, regs, _ := prepare(t, cfg)
	return ds[0], regs[0]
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
	d, reg := preparePushProcessingLimitDistributor(t, func(cfg *prepConfig) {
		cfg.ingestStorageKafka = cluster
		cfg.configure = func(cfg *Config) {
			cfg.RemoteTimeout = 10 * time.Second
			cfg.PushWrappers = append(cfg.PushWrappers, func(next PushFunc) PushFunc {
				return func(ctx context.Context, req *Request) error {
					processing <- struct{}{}
					<-allowProcessing
					return next(ctx, req)
				}
			})
		}
	})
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
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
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
	d, _ := preparePushProcessingLimitDistributor(t, nil)
	ctx := user.InjectOrgID(t.Context(), "user")

	for range 3 {
		err := d.PushWithMiddlewares(ctx, newRequest(func() (*mimirpb.WriteRequest, func(), int, error) {
			return nil, nil, 0, context.DeadlineExceeded
		}))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Empty(t, d.pushProcessingLimiter.slots)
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
			d, _ := preparePushProcessingLimitDistributor(t, func(cfg *prepConfig) {
				cfg.numIngesters, cfg.happyIngesters, cfg.replicationFactor = 1, 1, 1
				cfg.ingestStorageEnabled = tc.ingestStorage
				cfg.configure = func(cfg *Config) {
					cfg.IngestStorageConfig.Migration.DistributorSendToIngestersEnabled = tc.sendToIngesters
				}
			})
			require.Equal(t, tc.expected, d.pushProcessingLimiter != nil)
		})
	}
}

// blockingCall stands in for a call over the network. It blocks until finish is closed.
type blockingCall struct{ started, finish chan struct{} }

func (c blockingCall) wait() {
	c.started <- struct{}{}
	<-c.finish
}

type blockingKV struct {
	kv.Client
	call blockingCall
}

func (c blockingKV) CAS(ctx context.Context, key string, f func(in any) (out any, retry bool, err error)) error {
	c.call.wait()
	return c.Client.CAS(ctx, key, f)
}

type blockingBody struct {
	io.Reader
	call blockingCall
	once *sync.Once
}

func (b blockingBody) Read(p []byte) (int, error) {
	b.once.Do(b.call.wait)
	return b.Reader.Read(p)
}

func TestDistributor_PushProcessingSlotIsFreeWhileWaitingForNetwork(t *testing.T) {
	request := func() *mimirpb.WriteRequest {
		var series []mimirpb.PreallocTimeseries
		for _, metric := range []string{"metric_a", "metric_d"} { // In different read compartments.
			series = append(series, makeTimeseries([]string{model.MetricNameLabel, metric, "cluster", "cluster", "__replica__", "replica"}, makeSamples(time.Now().UnixMilli(), 1), nil, nil))
		}
		return &mimirpb.WriteRequest{Timeseries: series}
	}
	push := func(ctx context.Context, d *Distributor) error {
		_, err := d.Push(ctx, request())
		return err
	}
	withUsageTracker := func(d *Distributor, call blockingCall) *Distributor {
		usageTracker := &usageTrackerClientMock{}
		usageTracker.On("CanTrackAsync", mock.Anything).Return(false)
		usageTracker.On("TrackSeries", mock.Anything, mock.Anything, mock.Anything).Run(func(mock.Arguments) { call.wait() }).Return([]uint64(nil), nil)
		d.usageTrackerClient = usageTracker
		return d
	}

	for name, tc := range map[string]struct {
		prepare func(t *testing.T, call blockingCall) *Distributor
		push    func(ctx context.Context, d *Distributor, call blockingCall) error
		calls   int
	}{
		"usage-tracker": {
			prepare: func(t *testing.T, call blockingCall) *Distributor {
				d, _ := preparePushProcessingLimitDistributor(t, nil)
				return withUsageTracker(d, call)
			},
			calls: 1,
		},
		"usage-tracker, when the request is split by read compartment": {
			prepare: func(t *testing.T, call blockingCall) *Distributor {
				d, _, _ := prepareCompartmentsTestDistributor(t, 3)
				d.pushProcessingLimiter = newPushProcessingLimiter(PushProcessingLimitConfig{Enabled: true, MaxConcurrency: 1}, nil)
				return withUsageTracker(d, call)
			},
			calls: 2,
		},
		"HA tracker": {
			prepare: func(t *testing.T, call blockingCall) *Distributor {
				store, closer := consul.NewInMemoryClient(GetReplicaDescCodec(), log.NewNopLogger(), nil)
				t.Cleanup(func() { require.NoError(t, closer.Close()) })
				d, _ := preparePushProcessingLimitDistributor(t, func(cfg *prepConfig) {
					cfg.limits.AcceptHASamples = true
					cfg.configure = func(cfg *Config) {
						cfg.HATrackerConfig = HATrackerConfig{EnableHATracker: true, KVStore: kv.Config{Mock: blockingKV{store, call}}}
					}
				})
				return d
			},
			calls: 1,
		},
		"HTTP body": {
			prepare: func(t *testing.T, _ blockingCall) *Distributor {
				d, _ := preparePushProcessingLimitDistributor(t, nil)
				return d
			},
			push: func(ctx context.Context, d *Distributor, call blockingCall) error {
				protobuf, err := request().Marshal()
				if err != nil {
					return err
				}
				body := blockingBody{bytes.NewReader(snappy.Encode(nil, protobuf)), call, &sync.Once{}}
				response := httptest.NewRecorder()
				Handler(1<<20, nil, nil, false, false, d.limits, RetryConfig{}, d.PushWithMiddlewares, newPushMetrics(prometheus.NewRegistry()), log.NewNopLogger()).
					ServeHTTP(response, httptest.NewRequestWithContext(ctx, http.MethodPost, "/", body))
				if response.Code != http.StatusOK {
					return errors.New(response.Body.String())
				}
				return nil
			},
			calls: 1,
		},
	} {
		t.Run(name, func(t *testing.T) {
			call := blockingCall{started: make(chan struct{}), finish: make(chan struct{})}
			d := tc.prepare(t, call)
			ctx := user.InjectOrgID(t.Context(), "user")

			done := make(chan error, 1)
			go func() {
				if tc.push != nil {
					done <- tc.push(ctx, d, call)
				} else {
					done <- push(ctx, d)
				}
			}()
			for range tc.calls {
				select {
				case <-call.started:
				case err := <-done:
					t.Fatalf("the request didn't wait for the network: %v", err)
				}
			}
			require.Empty(t, d.pushProcessingLimiter.slots)

			close(call.finish)
			require.NoError(t, <-done)
			require.Empty(t, d.pushProcessingLimiter.slots)
		})
	}
}

type inMemoryBody struct{ *bytes.Buffer }

func (inMemoryBody) Close() error                 { return nil }
func (b inMemoryBody) BytesBuffer() *bytes.Buffer { return b.Buffer }

func TestRequest_BufferBody(t *testing.T) {
	const maxSize = 4
	for name, tc := range map[string]struct {
		body          io.Reader
		contentLength int64
		expected      string
		expectedErr   error
	}{
		"known size":   {body: strings.NewReader("1234"), contentLength: 4, expected: "1234"},
		"unknown size": {body: strings.NewReader("1234"), contentLength: -1, expected: "1234"},
		"too large":    {body: strings.NewReader("123456"), contentLength: -1, expected: "12345"},
		// The HTTP server returns this error once, and then io.EOF.
		"cut off": {body: io.MultiReader(strings.NewReader("12"), iotest.ErrReader(io.ErrUnexpectedEOF)), contentLength: 4, expected: "12", expectedErr: io.ErrUnexpectedEOF},
	} {
		t.Run(name, func(t *testing.T) {
			r := &http.Request{Body: io.NopCloser(tc.body), ContentLength: tc.contentLength}
			newHTTPRequest(r, maxSize, nil).bufferBody()
			_, _ = io.Copy(io.Discard, tc.body)

			actual, err := io.ReadAll(r.Body)
			require.Equal(t, tc.expected, string(actual))
			require.ErrorIs(t, err, tc.expectedErr)
		})
	}

	for name, body := range map[string]io.ReadCloser{
		"already in memory":     inMemoryBody{bytes.NewBufferString("1234")},
		"declared as too large": io.NopCloser(strings.NewReader("12345")),
	} {
		t.Run(name, func(t *testing.T) {
			r := &http.Request{Body: body, ContentLength: 5}
			if name == "already in memory" {
				r.ContentLength = 4
			}
			newHTTPRequest(r, maxSize, nil).bufferBody()
			require.Equal(t, body, r.Body)
		})
	}
}
