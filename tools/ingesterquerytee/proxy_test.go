// SPDX-License-Identifier: AGPL-3.0-only

package ingesterquerytee

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/middleware"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/mimirpb"
)

type testIngester struct {
	client.UnimplementedIngesterServer
	labelNames func(context.Context, *client.LabelNamesRequest) (*client.LabelNamesResponse, error)
	query      func(*client.QueryRequest, client.Ingester_QueryStreamServer) error
	search     func(*client.SearchLabelNamesRequest, client.Ingester_SearchLabelNamesServer) error
	pushes     atomic.Int32
}

type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (s *testIngester) LabelNames(ctx context.Context, req *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
	if s.labelNames != nil {
		return s.labelNames(ctx, req)
	}
	return &client.LabelNamesResponse{LabelNames: []string{"a"}}, nil
}
func (s *testIngester) QueryStream(req *client.QueryRequest, stream client.Ingester_QueryStreamServer) error {
	return s.query(req, stream)
}
func (s *testIngester) SearchLabelNames(req *client.SearchLabelNamesRequest, stream client.Ingester_SearchLabelNamesServer) error {
	return s.search(req, stream)
}

func (s *testIngester) Push(context.Context, *mimirpb.WriteRequest) (*mimirpb.WriteResponse, error) {
	s.pushes.Add(1)
	return &mimirpb.WriteResponse{}, nil
}

func testConnection(t testing.TB, srv *grpc.Server) *grpc.ClientConn {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	done := make(chan error, 1)
	go func() { done <- srv.Serve(lis) }()
	t.Cleanup(func() { srv.Stop(); require.NoError(t, <-done); require.NoError(t, lis.Close()) })
	conn, err := grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return conn
}

func testBackend(t testing.TB, backend *testIngester) *grpc.ClientConn {
	t.Helper()
	srv := grpc.NewServer()
	client.RegisterIngesterServer(srv, backend)
	return testConnection(t, srv)
}

func testProxy(t *testing.T, primary, shadow *testIngester, cfg Config) (*Proxy, client.IngesterClient) {
	t.Helper()
	return testProxyWithLogger(t, primary, shadow, cfg, log.NewNopLogger())
}

func testProxyWithLogger(t testing.TB, primary, shadow *testIngester, cfg Config, logger log.Logger, otherShadows ...*testIngester) (*Proxy, client.IngesterClient) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	shadows := []grpc.ClientConnInterface{testBackend(t, shadow)}
	for _, backend := range otherShadows {
		shadows = append(shadows, testBackend(t, backend))
	}
	p, err := New(ctx, cfg, testBackend(t, primary), shadows, prometheus.NewRegistry(), logger)
	require.NoError(t, err)
	rpcLog := middleware.GRPCServerLog{Log: log.NewNopLogger(), DisableRequestSuccessLog: true}
	srv := grpc.NewServer(grpc.ForceServerCodecV2(WireCodec{}), grpc.UnknownServiceHandler(p.Handler), grpc.StreamInterceptor(rpcLog.StreamServerInterceptor))
	return p, client.NewIngesterClient(testConnection(t, srv))
}

func awaitOutcome(t *testing.T, p *Proxy, method, result string) {
	t.Helper()
	require.Eventually(t, func() bool { return testutil.ToFloat64(p.comparisons.WithLabelValues(method, "shadow", result)) == 1 }, 5*time.Second, time.Millisecond)
}

func testMetadata(ctx context.Context) metadata.MD {
	md := metadata.MD{}
	for _, key := range []string{"x-scope-orgid", "__consistency_level__", "__consistency_offsets__", "__only_replica__", "x-tee-test"} {
		md[key] = metadata.ValueFromIncomingContext(ctx, key)
	}
	return md
}

func TestProxyUnaryMetadataAndAsyncComparison(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	seen := make(chan metadata.MD, 1)
	primary := &testIngester{labelNames: func(ctx context.Context, _ *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
		seen <- testMetadata(ctx)
		if err := grpc.SendHeader(ctx, metadata.Pairs("primary-header", "yes")); err != nil {
			return nil, err
		}
		if err := grpc.SetTrailer(ctx, metadata.Pairs("primary-trailer", "yes")); err != nil {
			return nil, err
		}
		return &client.LabelNamesResponse{LabelNames: []string{"a", "b"}}, nil
	}}
	shadowSeen := make(chan metadata.MD, 1)
	shadow := &testIngester{labelNames: func(ctx context.Context, _ *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
		shadowSeen <- testMetadata(ctx)
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return &client.LabelNamesResponse{LabelNames: []string{"b", "a"}}, nil
	}}
	p, cli := testProxy(t, primary, shadow, testConfig())
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs("x-scope-orgid", "tenant", "__consistency_level__", "strong", "__consistency_offsets__", "v1=0:123", "__only_replica__", "true", "x-tee-test", "custom-value"))
	var header, trailer metadata.MD
	resp, err := cli.LabelNames(ctx, &client.LabelNamesRequest{}, grpc.Header(&header), grpc.Trailer(&trailer))
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, resp.LabelNames)
	require.Equal(t, []string{"yes"}, header.Get("primary-header"))
	require.Equal(t, []string{"yes"}, trailer.Get("primary-trailer"))
	for _, md := range []metadata.MD{<-seen, <-shadowSeen} {
		require.Equal(t, []string{"tenant"}, md.Get("x-scope-orgid"))
		require.Equal(t, []string{"strong"}, md.Get("__consistency_level__"))
		require.Equal(t, []string{"v1=0:123"}, md.Get("__consistency_offsets__"))
		require.Equal(t, []string{"true"}, md.Get("__only_replica__"))
		require.Equal(t, []string{"custom-value"}, md.Get("x-tee-test"))
	}
	// Returning from the caller cancels its server context; the shadow must finish independently.
	release <- struct{}{}
	awaitOutcome(t, p, "LabelNames", "match")
}

func TestProxyShadowTimeoutAndMismatch(t *testing.T) {
	t.Run("timeout", func(t *testing.T) {
		cfg := testConfig()
		cfg.ShadowTimeout = 20 * time.Millisecond
		shadow := &testIngester{labelNames: func(ctx context.Context, _ *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}}
		p, cli := testProxy(t, &testIngester{}, shadow, cfg)
		resp, err := cli.LabelNames(t.Context(), &client.LabelNamesRequest{})
		require.NoError(t, err)
		require.Equal(t, []string{"a"}, resp.LabelNames)
		awaitOutcome(t, p, "LabelNames", "unavailable")
	})
	t.Run("mismatch", func(t *testing.T) {
		shadow := &testIngester{labelNames: func(context.Context, *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
			return &client.LabelNamesResponse{LabelNames: []string{"b"}}, nil
		}}
		p, cli := testProxy(t, &testIngester{}, shadow, testConfig())
		_, err := cli.LabelNames(t.Context(), &client.LabelNamesRequest{})
		require.NoError(t, err)
		awaitOutcome(t, p, "LabelNames", "mismatch")
	})
	t.Run("primary status and trailer", func(t *testing.T) {
		primary := &testIngester{labelNames: func(ctx context.Context, _ *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
			if err := grpc.SetTrailer(ctx, metadata.Pairs("reason", "primary")); err != nil {
				return nil, err
			}
			return nil, status.Error(codes.ResourceExhausted, "primary limit")
		}}
		p, cli := testProxy(t, primary, &testIngester{}, testConfig())
		var trailer metadata.MD
		_, err := cli.LabelNames(t.Context(), &client.LabelNamesRequest{}, grpc.Trailer(&trailer))
		require.Equal(t, codes.ResourceExhausted, status.Code(err))
		require.Equal(t, "primary limit", status.Convert(err).Message())
		require.Equal(t, []string{"primary"}, trailer.Get("reason"))
		awaitOutcome(t, p, "LabelNames", "primary_error")
	})
}

func TestUnavailableIsMetricOnlyAndNeverReturnsShadow(t *testing.T) {
	for _, test := range []struct {
		name            string
		primary, shadow error
	}{
		{"shadow unavailable", nil, status.Error(codes.Unavailable, "spot instance gone")},
		{"primary unavailable", status.Error(codes.Unavailable, "spot instance gone"), nil},
		{"both unavailable", status.Error(codes.Unavailable, "primary gone"), status.Error(codes.Unavailable, "shadow gone")},
		{"shadow timed out", nil, status.Error(codes.DeadlineExceeded, "shadow timed out")},
		{"primary timed out", status.Error(codes.DeadlineExceeded, "primary timed out"), nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			primary := &testIngester{labelNames: func(context.Context, *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
				if test.primary != nil {
					return nil, test.primary
				}
				return &client.LabelNamesResponse{LabelNames: []string{"primary"}}, nil
			}}
			shadow := &testIngester{labelNames: func(context.Context, *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
				if test.shadow != nil {
					return nil, test.shadow
				}
				return &client.LabelNamesResponse{LabelNames: []string{"shadow"}}, nil
			}}
			var logs logBuffer
			p, cli := testProxyWithLogger(t, primary, shadow, testConfig(), log.NewLogfmtLogger(log.NewSyncWriter(&logs)))
			resp, err := cli.LabelNames(t.Context(), &client.LabelNamesRequest{})
			if test.primary != nil {
				require.Nil(t, resp)
				require.Equal(t, status.Code(test.primary), status.Code(err))
				require.Equal(t, status.Convert(test.primary).Message(), status.Convert(err).Message())
			} else {
				require.NoError(t, err)
				require.Equal(t, []string{"primary"}, resp.LabelNames)
			}
			awaitOutcome(t, p, "LabelNames", "unavailable")
			require.Eventually(t, func() bool { return len(p.slots) == 0 }, time.Second, time.Millisecond)
			require.Empty(t, logs.String())
		})
	}
}

func TestUnavailableStreamNeverFallsBackToShadow(t *testing.T) {
	frames := streamFrames(t, floatChunk(t, []int64{100}, []float64{1}))
	primary := &testIngester{query: func(_ *client.QueryRequest, stream client.Ingester_QueryStreamServer) error {
		var msg client.QueryStreamResponse
		if err := msg.Unmarshal(frames[0]); err != nil {
			return err
		}
		if err := stream.Send(&msg); err != nil {
			return err
		}
		return status.Error(codes.Unavailable, "primary disappeared mid-stream")
	}}
	shadow := &testIngester{query: func(_ *client.QueryRequest, stream client.Ingester_QueryStreamServer) error {
		for _, f := range frames {
			var msg client.QueryStreamResponse
			if err := msg.Unmarshal(f); err != nil {
				return err
			}
			if err := stream.Send(&msg); err != nil {
				return err
			}
		}
		return nil
	}}
	var logs logBuffer
	p, cli := testProxyWithLogger(t, primary, shadow, testConfig(), log.NewLogfmtLogger(log.NewSyncWriter(&logs)))
	s, err := cli.QueryStream(t.Context(), &client.QueryRequest{StartTimestampMs: 100, EndTimestampMs: 100})
	require.NoError(t, err)
	msg, err := s.Recv()
	require.NoError(t, err)
	require.Equal(t, frames[0], wire(t, msg))
	msg, err = s.Recv()
	require.Nil(t, msg)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Equal(t, "primary disappeared mid-stream", status.Convert(err).Message())
	awaitOutcome(t, p, "QueryStream", "unavailable")
	require.Eventually(t, func() bool { return len(p.slots) == 0 }, time.Second, time.Millisecond)
	require.Empty(t, logs.String())
}

func TestBackendErrorDetailsAreNotLogged(t *testing.T) {
	const sensitive = "tenant-secret\nforged-log-entry"
	shadow := &testIngester{labelNames: func(context.Context, *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
		return nil, status.Error(codes.Internal, sensitive)
	}}
	var logs logBuffer
	p, cli := testProxyWithLogger(t, &testIngester{}, shadow, testConfig(), log.NewLogfmtLogger(log.NewSyncWriter(&logs)))
	ctx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("x-scope-orgid", "tenant-secret", "authorization", "tenant-secret"))
	resp, err := cli.LabelNames(ctx, &client.LabelNamesRequest{})
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, resp.LabelNames)
	awaitOutcome(t, p, "LabelNames", "shadow_error")
	require.Eventually(t, func() bool { return len(p.slots) == 0 }, time.Second, time.Millisecond)
	require.Contains(t, logs.String(), "result=shadow_error")
	require.NotContains(t, logs.String(), "tenant-secret")
	require.NotContains(t, logs.String(), "forged-log-entry")
}

func TestProxyStreamingReturnsBeforeShadow(t *testing.T) {
	frames := streamFrames(t, floatChunk(t, []int64{100, 200}, []float64{1, 2}))
	send := func(stream client.Ingester_QueryStreamServer) error {
		if err := stream.SendHeader(metadata.Pairs("stream-header", "yes")); err != nil {
			return err
		}
		stream.SetTrailer(metadata.Pairs("stream-trailer", "yes"))
		for _, f := range frames {
			var msg client.QueryStreamResponse
			if err := msg.Unmarshal(f); err != nil {
				return err
			}
			if err := stream.Send(&msg); err != nil {
				return err
			}
		}
		return nil
	}
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	primary := &testIngester{query: func(_ *client.QueryRequest, stream client.Ingester_QueryStreamServer) error { return send(stream) }}
	shadow := &testIngester{query: func(_ *client.QueryRequest, stream client.Ingester_QueryStreamServer) error {
		select {
		case <-release:
			return send(stream)
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}}
	p, cli := testProxy(t, primary, shadow, testConfig())
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	s, err := cli.QueryStream(ctx, &client.QueryRequest{StartTimestampMs: 100, EndTimestampMs: 200})
	require.NoError(t, err)
	for _, f := range frames {
		msg, err := s.Recv()
		require.NoError(t, err)
		require.Equal(t, f, wire(t, msg))
	}
	_, err = s.Recv()
	require.ErrorIs(t, err, io.EOF)
	header, err := s.Header()
	require.NoError(t, err)
	require.Equal(t, []string{"yes"}, header.Get("stream-header"))
	require.Equal(t, []string{"yes"}, s.Trailer().Get("stream-trailer"))
	release <- struct{}{}
	awaitOutcome(t, p, "QueryStream", "match")
}

func TestProxyLimitsAndWrites(t *testing.T) {
	t.Run("capture limit", func(t *testing.T) {
		cfg := testConfig()
		cfg.MaxResponseBytes = 1
		p, cli := testProxy(t, &testIngester{}, &testIngester{}, cfg)
		resp, err := cli.LabelNames(t.Context(), &client.LabelNamesRequest{})
		require.NoError(t, err)
		require.Equal(t, []string{"a"}, resp.LabelNames)
		awaitOutcome(t, p, "LabelNames", "limit")
	})
	t.Run("saturation", func(t *testing.T) {
		cfg := testConfig()
		cfg.MaxConcurrent = 1
		var calls atomic.Int32
		shadow := &testIngester{labelNames: func(context.Context, *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
			calls.Inc()
			return &client.LabelNamesResponse{LabelNames: []string{"a"}}, nil
		}}
		p, cli := testProxy(t, &testIngester{}, shadow, cfg)
		p.slots <- struct{}{}
		_, err := cli.LabelNames(t.Context(), &client.LabelNamesRequest{})
		require.NoError(t, err)
		awaitOutcome(t, p, "LabelNames", "skipped")
		require.Eventually(t, func() bool { return calls.Load() == 1 }, time.Second, time.Millisecond)
		<-p.slots
	})
	t.Run("sample rate zero", func(t *testing.T) {
		cfg := testConfig()
		cfg.SampleRate = 0
		var calls atomic.Int32
		shadow := &testIngester{labelNames: func(context.Context, *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
			calls.Inc()
			return &client.LabelNamesResponse{LabelNames: []string{"a"}}, nil
		}}
		p, cli := testProxy(t, &testIngester{}, shadow, cfg)
		_, err := cli.LabelNames(t.Context(), &client.LabelNamesRequest{})
		require.NoError(t, err)
		awaitOutcome(t, p, "LabelNames", "skipped")
		require.Eventually(t, func() bool { return calls.Load() == 1 }, time.Second, time.Millisecond)
	})
	t.Run("push primary only", func(t *testing.T) {
		primary, shadow := &testIngester{}, &testIngester{}
		_, cli := testProxy(t, primary, shadow, testConfig())
		_, err := cli.Push(t.Context(), &mimirpb.WriteRequest{})
		require.NoError(t, err)
		require.Equal(t, int32(1), primary.pushes.Load())
		require.Zero(t, shadow.pushes.Load())
	})
}

func TestWireCodecTypedFallbackAndOwnership(t *testing.T) {
	c := WireCodec{}
	msg := &grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_SERVING}
	encoded, err := c.Marshal(msg)
	require.NoError(t, err)
	data := encoded.Materialize()
	// gRPC hands Unmarshal messages split over several buffers.
	split := mem.BufferSlice{mem.SliceBuffer(data[:1]), mem.SliceBuffer(data[1:])}
	var decoded grpc_health_v1.HealthCheckResponse
	require.NoError(t, c.Unmarshal(split, &decoded))
	require.Equal(t, msg.Status, decoded.Status)
	f := frame("a longer previous frame")
	require.NoError(t, c.Unmarshal(split, &f))
	require.Equal(t, data, []byte(f))
	data[0] = 0
	require.NotEqual(t, data, []byte(f))
	var d discard
	require.NoError(t, c.Unmarshal(split, &d))
	marshaled, err := c.Marshal(&f)
	require.NoError(t, err)
	require.Equal(t, []byte(f), marshaled.Materialize())
}

type testDownstreamTransport struct {
	grpc.ServerTransportStream
	method string
}

func (s testDownstreamTransport) Method() string { return s.method }

type failingDownstream struct {
	grpc.ServerStream
	ctx                  context.Context
	headerErr, outputErr error
	writeDelay           time.Duration
}

func (s failingDownstream) Context() context.Context { return s.ctx }
func (s failingDownstream) RecvMsg(any) error        { return nil }
func (s failingDownstream) SendHeader(metadata.MD) error {
	time.Sleep(s.writeDelay)
	return s.headerErr
}
func (s failingDownstream) SendMsg(any) error {
	time.Sleep(s.writeDelay)
	return s.outputErr
}
func (s failingDownstream) SetTrailer(metadata.MD) {}

type unfinishedUpstream struct {
	grpc.ClientConnInterface
	grpc.ClientStream
	ctx            context.Context
	trailersCalled bool
	received       bool
	readDelay      time.Duration
}

func (s *unfinishedUpstream) NewStream(ctx context.Context, _ *grpc.StreamDesc, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
	s.ctx = ctx
	return s, nil
}

func (*unfinishedUpstream) Header() (metadata.MD, error) { return nil, nil }
func (*unfinishedUpstream) SendMsg(any) error            { return nil }
func (*unfinishedUpstream) CloseSend() error             { return nil }
func (s *unfinishedUpstream) RecvMsg(any) error {
	if s.received {
		return io.EOF
	}
	time.Sleep(s.readDelay)
	s.received = true
	return nil
}
func (s *unfinishedUpstream) Trailer() metadata.MD {
	s.trailersCalled = true
	return nil
}

func TestProxyDoesNotReadTrailersAfterDownstreamWriteFailure(t *testing.T) {
	for _, failHeader := range []bool{true, false} {
		t.Run(fmt.Sprintf("failHeader=%t", failHeader), func(t *testing.T) {
			writeErr := status.Error(codes.Internal, "downstream write failed")
			downstream := failingDownstream{ctx: grpc.NewContextWithServerTransportStream(t.Context(), testDownstreamTransport{method: "/grpc.health.v1.Health/Check"})}
			if failHeader {
				downstream.headerErr = writeErr
			} else {
				downstream.outputErr = writeErr
			}
			upstream := &unfinishedUpstream{}
			proxy := &Proxy{primary: upstream}

			require.ErrorIs(t, proxy.Handler(nil, downstream), writeErr)
			require.False(t, upstream.trailersCalled)
			require.ErrorIs(t, upstream.ctx.Err(), context.Canceled)
		})
	}
}

func TestProxyPrimaryTimingExcludesDownstreamWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const upstreamTime = 2 * time.Second
		const downstreamTime = 3 * time.Second
		ctx := grpc.NewContextWithServerTransportStream(t.Context(), testDownstreamTransport{method: "/cortex.Ingester/QueryStream"})
		upstream := &unfinishedUpstream{readDelay: upstreamTime}
		cfg := testConfig()
		cfg.PodIndex, cfg.ShadowPodCount = 1, 1
		p, err := New(ctx, cfg, upstream, []grpc.ClientConnInterface{nil}, prometheus.NewRegistry(), log.NewNopLogger())
		require.NoError(t, err)

		start := time.Now()
		require.NoError(t, p.Handler(nil, failingDownstream{ctx: ctx, writeDelay: downstreamTime}))
		require.Equal(t, upstreamTime+2*downstreamTime, time.Since(start))

		var metric dto.Metric
		observer := p.duration.WithLabelValues("QueryStream", "primary")
		require.NoError(t, observer.(prometheus.Metric).Write(&metric))
		require.Equal(t, upstreamTime.Seconds(), metric.GetHistogram().GetSampleSum())
	})
}

func TestProxyCallerCancellation(t *testing.T) {
	primaryStarted := make(chan struct{})
	primaryCanceled := make(chan struct{})
	primary := &testIngester{labelNames: func(ctx context.Context, _ *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
		close(primaryStarted)
		<-ctx.Done()
		close(primaryCanceled)
		return nil, ctx.Err()
	}}
	p, cli := testProxy(t, primary, &testIngester{}, testConfig())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := cli.LabelNames(ctx, &client.LabelNamesRequest{}); done <- err }()
	select {
	case <-primaryStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("primary was not called")
	}
	cancel()
	select {
	case err := <-done:
		require.Equal(t, codes.Canceled, status.Code(err))
	case <-time.After(5 * time.Second):
		t.Fatal("caller was not canceled")
	}
	select {
	case <-primaryCanceled:
	case <-time.After(5 * time.Second):
		t.Fatal("primary was not canceled")
	}
	awaitOutcome(t, p, "LabelNames", "primary_error")
	require.Eventually(t, func() bool { return len(p.slots) == 0 }, time.Second, time.Millisecond)
}

func TestProxyDrainsShadowBeyondComparisonBudget(t *testing.T) {
	for _, compare := range []bool{true, false} {
		t.Run(fmt.Sprint(compare), func(t *testing.T) {
			cfg := testConfig()
			cfg.MaxResponseBytes = 1
			if !compare {
				cfg.SampleRate = 0
			}
			done := make(chan error, 1)
			primary := &testIngester{query: func(_ *client.QueryRequest, stream client.Ingester_QueryStreamServer) error {
				return stream.Send(&client.QueryStreamResponse{IsEndOfSeriesStream: true})
			}}
			shadow := &testIngester{query: func(_ *client.QueryRequest, stream client.Ingester_QueryStreamServer) error {
				msg := &client.QueryStreamResponse{StreamingSeries: []client.QueryStreamSeries{{Labels: []mimirpb.LabelAdapter{{Name: "test", Value: strings.Repeat("x", 256<<10)}}}}}
				for range 16 {
					if err := stream.Send(msg); err != nil {
						done <- err
						return err
					}
				}
				done <- nil
				return nil
			}}
			p, cli := testProxy(t, primary, shadow, cfg)
			s, err := cli.QueryStream(t.Context(), &client.QueryRequest{})
			require.NoError(t, err)
			_, err = s.Recv()
			require.NoError(t, err)
			_, err = s.Recv()
			require.ErrorIs(t, err, io.EOF)
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("shadow response was not fully drained")
			}
			result := "skipped"
			if compare {
				result = "limit"
			}
			awaitOutcome(t, p, "QueryStream", result)
			require.Eventually(t, func() bool {
				return testutil.ToFloat64(p.mirrored.WithLabelValues("QueryStream", "shadow", "success")) == 1
			}, time.Second, time.Millisecond)
		})
	}
}

func TestProxyMismatchDiagnostics(t *testing.T) {
	for _, logQuery := range []bool{false, true} {
		t.Run(fmt.Sprint(logQuery), func(t *testing.T) {
			cfg := testConfig()
			cfg.LogMismatchedQueries = logQuery
			cfg.LogMismatchedSamples = logQuery
			logs := &logBuffer{}
			backend := func(values []float64) *testIngester {
				frames := streamFrames(t, floatChunk(t, []int64{100, 200}, values))
				return &testIngester{query: func(_ *client.QueryRequest, stream client.Ingester_QueryStreamServer) error {
					for _, f := range frames {
						var msg client.QueryStreamResponse
						if err := msg.Unmarshal(f); err != nil {
							return err
						}
						if err := stream.Send(&msg); err != nil {
							return err
						}
					}
					return nil
				}}
			}
			p, cli := testProxyWithLogger(t, backend([]float64{1, 2}), backend([]float64{1, 9}), cfg, log.NewLogfmtLogger(logs))
			ctx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("x-scope-orgid", "replay-tenant", "__consistency_level__", "strong", "__consistency_offsets__", "offsets-value", "__consistency_max_delay__", "2s", "__only_replica__", "true", "authorization", "Bearer private-token", "private-header", "do-not-log"))
			s, err := cli.QueryStream(ctx, &client.QueryRequest{StartTimestampMs: 100, EndTimestampMs: 200, Matchers: []*client.LabelMatcher{{Name: "secret_query", Value: "secret_value"}}})
			require.NoError(t, err)
			for {
				_, err = s.Recv()
				if err != nil {
					break
				}
			}
			require.ErrorIs(t, err, io.EOF)
			awaitOutcome(t, p, "QueryStream", "mismatch")
			require.Eventually(t, func() bool { return strings.Contains(logs.String(), "samples_with_different_values=1") }, time.Second, time.Millisecond)
			for _, field := range []string{"primary_series=1", "shadow_series=1", "primary_labels=1", "shadow_labels=1", "primary_samples=2", "shadow_samples=2"} {
				require.Contains(t, logs.String(), field)
			}
			if logQuery {
				require.Contains(t, logs.String(), "secret_query")
				require.Contains(t, logs.String(), "secret_value")
				require.Contains(t, logs.String(), "start_timestamp_ms")
				require.Contains(t, logs.String(), "replay-tenant")
				require.Contains(t, logs.String(), "offsets-value")
				require.Contains(t, logs.String(), "__consistency_max_delay__")
				require.Contains(t, logs.String(), "difference=")
				require.Contains(t, logs.String(), "0x4000000000000000")
				require.Contains(t, logs.String(), "0x4022000000000000")
			} else {
				require.NotContains(t, logs.String(), "secret_query")
				require.NotContains(t, logs.String(), "secret_value")
				require.NotContains(t, logs.String(), "replay-tenant")
				require.NotContains(t, logs.String(), "difference=")
			}
			require.NotContains(t, logs.String(), "private-token")
			require.NotContains(t, logs.String(), "do-not-log")
		})
	}
}

func TestProxyComparisonErrorDiagnostics(t *testing.T) {
	for _, backend := range []string{"primary", "shadow"} {
		for _, logQuery := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/%t", backend, logQuery), func(t *testing.T) {
				cfg := testConfig()
				cfg.LogMismatchedQueries = logQuery
				logs := &logBuffer{}
				good := func(_ *client.QueryRequest, stream client.Ingester_QueryStreamServer) error {
					return stream.Send(&client.QueryStreamResponse{IsEndOfSeriesStream: true})
				}
				bad := func(_ *client.QueryRequest, stream client.Ingester_QueryStreamServer) error {
					return stream.Send(&client.QueryStreamResponse{StreamingSeriesChunks: []client.QueryStreamSeriesChunks{{SeriesIndex: 5}}})
				}
				primary, shadow := &testIngester{query: good}, &testIngester{query: good}
				if backend == "primary" {
					primary.query = bad
				} else {
					shadow.query = bad
				}
				p, cli := testProxyWithLogger(t, primary, shadow, cfg, log.NewLogfmtLogger(logs))
				s, err := cli.QueryStream(t.Context(), &client.QueryRequest{StartTimestampMs: 100, EndTimestampMs: 200, Matchers: []*client.LabelMatcher{{Name: "secret_query", Value: "secret_value"}}})
				require.NoError(t, err)
				for {
					_, err = s.Recv()
					if err != nil {
						break
					}
				}
				require.ErrorIs(t, err, io.EOF)
				awaitOutcome(t, p, "QueryStream", "comparison_error")
				require.Eventually(t, func() bool { return strings.Contains(logs.String(), "backend="+backend) }, time.Second, time.Millisecond)
				require.Contains(t, logs.String(), "invalid series index or missing end marker")
				require.Contains(t, logs.String(), "primary_frames=1")
				require.Contains(t, logs.String(), "shadow_frames=1")
				if logQuery {
					require.Contains(t, logs.String(), "secret_query")
					require.Contains(t, logs.String(), "start_timestamp_ms")
				} else {
					require.NotContains(t, logs.String(), "secret_query")
					require.NotContains(t, logs.String(), "secret_value")
				}
			})
		}
	}
}

func TestProxyDetailedDiagnosticRateLimit(t *testing.T) {
	cfg := testConfig()
	cfg.LogMismatchedQueries, cfg.LogMismatchedSamples = true, true
	backend := func(value float64) *testIngester {
		frames := streamFrames(t, floatChunk(t, []int64{100}, []float64{value}))
		return &testIngester{query: func(_ *client.QueryRequest, stream client.Ingester_QueryStreamServer) error {
			for _, f := range frames {
				var msg client.QueryStreamResponse
				if err := msg.Unmarshal(f); err != nil {
					return err
				}
				if err := stream.Send(&msg); err != nil {
					return err
				}
			}
			return nil
		}}
	}
	logs := &logBuffer{}
	p, cli := testProxyWithLogger(t, backend(1), backend(2), cfg, log.NewLogfmtLogger(logs))
	p.diagnosticLogs = rate.NewLimiter(rate.Every(time.Hour), 1)
	for range 2 {
		s, err := cli.QueryStream(t.Context(), &client.QueryRequest{StartTimestampMs: 100, EndTimestampMs: 100})
		require.NoError(t, err)
		for {
			_, err = s.Recv()
			if err != nil {
				break
			}
		}
		require.ErrorIs(t, err, io.EOF)
	}
	require.Eventually(t, func() bool { return strings.Contains(logs.String(), "diagnostics_suppressed=true") }, time.Second, time.Millisecond)
	require.Equal(t, 1, strings.Count(logs.String(), "difference="))
	require.Equal(t, float64(2), testutil.ToFloat64(p.comparisons.WithLabelValues("QueryStream", "shadow", "mismatch")))
}

func TestProxyMismatchRetries(t *testing.T) {
	cfg := testConfig()
	cfg.MismatchRetries = 2
	cfg.MismatchRetryDelay = time.Millisecond
	// The backend's label names on each of its calls, the last one again after.
	labelNamesOnCalls := func(names ...[]string) *testIngester {
		calls := atomic.NewInt32(0)
		return &testIngester{labelNames: func(context.Context, *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
			call := min(int(calls.Inc())-1, len(names)-1)
			return &client.LabelNamesResponse{LabelNames: names[call]}, nil
		}}
	}
	for name, tc := range map[string]struct {
		primary *testIngester
		shadow  *testIngester
		result  string
		missing int
		extra   int
	}{
		"agrees on a retry":                  {&testIngester{}, labelNamesOnCalls([]string{"b"}, []string{"a"}), "match_after_retry", 0, 0},
		"differs by other items each time":   {&testIngester{}, labelNamesOnCalls([]string{"b"}, []string{"a", "c"}, []string{"a", "d"}), "match_after_retry", 0, 0},
		"the same items differ on every try": {&testIngester{}, labelNamesOnCalls([]string{"b"}, []string{"a", "b"}, []string{"b"}), "mismatch", 0, 1},
		"duplicate surplus shrinks": {
			labelNamesOnCalls([]string{"a", "a", "a"}, []string{"a", "a"}), &testIngester{}, "mismatch", 1, 0,
		},
		"duplicate surplus stays at two": {
			labelNamesOnCalls([]string{"a", "a", "a"}), &testIngester{}, "mismatch", 1, 0,
		},
	} {
		t.Run(name, func(t *testing.T) {
			logs := &logBuffer{}
			p, cli := testProxyWithLogger(t, tc.primary, tc.shadow, cfg, log.NewLogfmtLogger(logs))
			_, err := cli.LabelNames(t.Context(), &client.LabelNamesRequest{})
			require.NoError(t, err)
			awaitOutcome(t, p, "LabelNames", tc.result)
			require.Zero(t, testutil.ToFloat64(p.comparisons.WithLabelValues("LabelNames", "shadow", map[string]string{"mismatch": "match_after_retry", "match_after_retry": "mismatch"}[tc.result])))
			if tc.result == "mismatch" {
				want := fmt.Sprintf("retries=2 persistent_missing_from_shadow=%d persistent_extra_in_shadow=%d persistent_different_values=0", tc.missing, tc.extra)
				require.Eventually(t, func() bool { return strings.Contains(logs.String(), want) }, time.Second, time.Millisecond)
			}
		})
	}
}

func TestProxyCountsMismatchWhenRetryIsCanceled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig()
		cfg.MismatchRetries = 2
		cfg.MismatchRetryDelay = time.Hour
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		logs := &logBuffer{}
		p, err := New(ctx, cfg, nil, []grpc.ClientConnInterface{nil}, prometheus.NewRegistry(), log.NewLogfmtLogger(logs))
		require.NoError(t, err)

		p.retrySlots <- struct{}{}
		mismatch := &mismatchError{items: map[string]int{"missing": 1}}
		go p.retryMismatch(p.shadows[0], "/cortex.Ingester/LabelNames", "LabelNames", nil, nil, mismatch, time.Now(), nil, nil)
		synctest.Wait()
		require.Zero(t, testutil.ToFloat64(p.comparisons.WithLabelValues("LabelNames", "shadow", "mismatch")))

		cancel()
		synctest.Wait()
		require.Equal(t, float64(1), testutil.ToFloat64(p.comparisons.WithLabelValues("LabelNames", "shadow", "mismatch")))
		require.Zero(t, testutil.ToFloat64(p.comparisons.WithLabelValues("LabelNames", "shadow", "match_after_retry")))
		require.Empty(t, p.retrySlots)
		require.Contains(t, logs.String(), "retries=0 persistent_missing_from_shadow=1")
	})
}

func TestProxySearchMismatchRetries(t *testing.T) {
	cfg := testConfig()
	cfg.MismatchRetries = 2
	cfg.MismatchRetryDelay = time.Millisecond
	a := client.SearchResultBatch_Result{Value: "a", Score: 2}
	b := client.SearchResultBatch_Result{Value: "b", Score: 1}
	batch := func(results ...client.SearchResultBatch_Result) *client.SearchResultBatch {
		return &client.SearchResultBatch{Results: results}
	}
	backend := func(responses ...[]*client.SearchResultBatch) *testIngester {
		var calls atomic.Int32
		return &testIngester{search: func(_ *client.SearchLabelNamesRequest, stream client.Ingester_SearchLabelNamesServer) error {
			for _, response := range responses[min(int(calls.Inc())-1, len(responses)-1)] {
				if err := stream.Send(response); err != nil {
					return err
				}
			}
			return nil
		}}
	}
	for _, tc := range []struct {
		name   string
		shadow *testIngester
		want   string
	}{
		{"missing hit appears at the wrong rank", backend([]*client.SearchResultBatch{batch(a)}, []*client.SearchResultBatch{batch(b, a)}), "mismatch"},
		{"results stay in the wrong order", backend([]*client.SearchResultBatch{batch(b, a)}), "mismatch"},
		{"results agree across different batches on retry", backend([]*client.SearchResultBatch{batch(a)}, []*client.SearchResultBatch{batch(a), batch(b)}), "match_after_retry"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, cli := testProxy(t, backend([]*client.SearchResultBatch{batch(a, b)}), tc.shadow, cfg)
			stream, err := cli.SearchLabelNames(t.Context(), &client.SearchLabelNamesRequest{})
			require.NoError(t, err)
			for err == nil {
				_, err = stream.Recv()
			}
			require.ErrorIs(t, err, io.EOF)
			awaitOutcome(t, p, "SearchLabelNames", tc.want)
		})
	}
}

func TestProxyQueryStreamMismatchRetries(t *testing.T) {
	cfg := testConfig()
	cfg.MismatchRetries = 2
	cfg.MismatchRetryDelay = time.Millisecond
	cfg.LogMismatchedQueries, cfg.LogMismatchedSamples = true, true
	// The backend's samples on each of its calls, the last ones again after.
	backend := func(calls ...[]int64) *testIngester {
		call := atomic.NewInt32(0)
		return &testIngester{query: func(_ *client.QueryRequest, stream client.Ingester_QueryStreamServer) error {
			times := calls[min(int(call.Inc())-1, len(calls)-1)]
			values := make([]float64, len(times))
			for _, f := range streamFrames(t, floatChunk(t, times, values)) {
				var msg client.QueryStreamResponse
				if err := msg.Unmarshal(f); err != nil {
					return err
				}
				if err := stream.Send(&msg); err != nil {
					return err
				}
			}
			return nil
		}}
	}
	for name, tc := range map[string]struct {
		shadow              *testIngester
		result              string
		suppressDiagnostics bool
	}{
		// A sample written late, which the shadow hadn't consumed yet.
		"consumed by the retry":    {backend([]int64{100}, []int64{100, 150}), "match_after_retry", false},
		"missing every time":       {backend([]int64{100}), "mismatch", false},
		"diagnostics rate limited": {backend([]int64{100}), "mismatch", true},
	} {
		t.Run(name, func(t *testing.T) {
			logs := &logBuffer{}
			p, cli := testProxyWithLogger(t, backend([]int64{100, 150}), tc.shadow, cfg, log.NewLogfmtLogger(logs))
			if tc.suppressDiagnostics {
				p.diagnosticLogs = rate.NewLimiter(0, 0)
			}
			firstTenant := strings.Repeat("a", 200)
			secondTenant := strings.Repeat("b", 100)
			ctx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs(
				"x-scope-orgid", firstTenant, "x-scope-orgid", secondTenant,
				"__consistency_offsets__", "retry-offsets", "authorization", "private-token",
			))
			s, err := cli.QueryStream(ctx, &client.QueryRequest{StartTimestampMs: 100, EndTimestampMs: 200})
			require.NoError(t, err)
			for err == nil {
				_, err = s.Recv()
			}
			require.ErrorIs(t, err, io.EOF)
			awaitOutcome(t, p, "QueryStream", tc.result)
			if tc.result == "mismatch" {
				// The outcome is counted before it's logged.
				require.Eventually(t, func() bool {
					return strings.Contains(logs.String(), "retries=2 persistent_missing_from_shadow=1 persistent_extra_in_shadow=0 persistent_different_values=0")
				}, 5*time.Second, time.Millisecond)
				line := logs.String()
				require.Contains(t, line, "tenant_id_truncated=true tenant_id="+firstTenant+"|"+secondTenant[:55]+" ")
				require.NotContains(t, line, "private-token")
				if tc.suppressDiagnostics {
					require.Contains(t, line, "diagnostics_suppressed=true")
					require.NotContains(t, line, "replay=")
					require.NotContains(t, line, "query=")
					require.NotContains(t, line, "difference=")
				} else {
					require.Contains(t, line, "replay=")
					require.Contains(t, line, "query=")
					require.Contains(t, line, "difference=")
					require.Contains(t, line, "retry-offsets")
					require.Contains(t, line, `\"comparison_end_ms\":200`)
					require.Contains(t, line, `\"primary_address\":\"primary\"`)
					require.Contains(t, line, `\"shadow_address\":\"shadow\"`)
				}
			}
		})
	}
}

func TestProxyTwoShadows(t *testing.T) {
	backend := func(calls *atomic.Int32, names []string) *testIngester {
		return &testIngester{labelNames: func(ctx context.Context, _ *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
			calls.Inc()
			return &client.LabelNamesResponse{LabelNames: names}, nil
		}}
	}

	var primaryCalls, shadowCalls, shadow2Calls atomic.Int32
	cfg := testConfig()
	cfg.ShadowAddresses = append(cfg.ShadowAddresses, "shadow2")
	cfg.MaxConcurrent = 1
	cfg.Amplification = 2
	cfg.MismatchRetries = 1
	cfg.MismatchRetryDelay = time.Millisecond
	p, cli := testProxyWithLogger(t, backend(&primaryCalls, []string{"primary"}),
		backend(&shadowCalls, []string{"primary"}), cfg, log.NewNopLogger(),
		backend(&shadow2Calls, []string{"other"}))

	resp, err := cli.LabelNames(t.Context(), &client.LabelNamesRequest{})
	require.NoError(t, err)
	require.Equal(t, []string{"primary"}, resp.LabelNames)
	awaitOutcome(t, p, "LabelNames", "match")
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(p.comparisons.WithLabelValues("LabelNames", "shadow2", "mismatch")) == 1
	}, 5*time.Second, time.Millisecond)
	for _, name := range []string{"shadow", "shadow2"} {
		require.Equal(t, float64(1), testutil.ToFloat64(p.mirrored.WithLabelValues("LabelNames", name, "success")))
	}
	for _, name := range []string{"primary", "shadow", "shadow2"} {
		require.Eventually(t, func() bool {
			return testutil.ToFloat64(p.copies.WithLabelValues("LabelNames", name, "success")) == 1
		}, 5*time.Second, time.Millisecond)
	}
	require.Equal(t, int32(3), primaryCalls.Load())
	require.Equal(t, int32(2), shadowCalls.Load())
	require.Equal(t, int32(3), shadow2Calls.Load())
}

func TestProxyAmplification(t *testing.T) {
	counting := func(calls *atomic.Int32, release <-chan struct{}) *testIngester {
		return &testIngester{labelNames: func(ctx context.Context, _ *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
			calls.Inc()
			if release != nil {
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return &client.LabelNamesResponse{LabelNames: []string{"a"}}, nil
		}}
	}
	copies := func(p *Proxy, backend, result string) float64 {
		return testutil.ToFloat64(p.copies.WithLabelValues("LabelNames", backend, result))
	}

	t.Run("copies go to both ingesters, and are counted", func(t *testing.T) {
		var primaryCalls, shadowCalls atomic.Int32
		cfg := testConfig()
		cfg.SampleRate = 0
		cfg.Amplification = 3
		p, cli := testProxy(t, counting(&primaryCalls, nil), counting(&shadowCalls, nil), cfg)

		_, err := cli.LabelNames(t.Context(), &client.LabelNamesRequest{})
		require.NoError(t, err)

		require.Eventually(t, func() bool { return copies(p, "primary", "success") == 2 && copies(p, "shadow", "success") == 2 }, 5*time.Second, time.Millisecond)
		require.Eventually(t, func() bool { return primaryCalls.Load() == 3 && shadowCalls.Load() == 3 }, 5*time.Second, time.Millisecond, "the read and its two copies, on each")
		require.Equal(t, float64(1), testutil.ToFloat64(p.mirrored.WithLabelValues("LabelNames", "shadow", "success")), "copies aren't counted as mirrored reads")
	})

	t.Run("a fraction adds a copy as often", func(t *testing.T) {
		var primaryCalls, shadowCalls atomic.Int32
		cfg := testConfig()
		cfg.SampleRate = 0
		cfg.Amplification = 1.5
		p, cli := testProxy(t, counting(&primaryCalls, nil), counting(&shadowCalls, nil), cfg)

		const reads = 400
		for range reads {
			_, err := cli.LabelNames(t.Context(), &client.LabelNamesRequest{})
			require.NoError(t, err)
		}
		require.Eventually(t, func() bool {
			return testutil.ToFloat64(p.mirrored.WithLabelValues("LabelNames", "shadow", "success")) == reads
		}, 5*time.Second, time.Millisecond)
		require.Eventually(t, func() bool {
			return float64(shadowCalls.Load()) == reads+copies(p, "shadow", "success") && float64(primaryCalls.Load()) == reads+copies(p, "primary", "success")
		}, 5*time.Second, time.Millisecond)
		require.Equal(t, copies(p, "primary", "success"), copies(p, "shadow", "success"), "both see the same copies")
		require.InDelta(t, reads/2, copies(p, "shadow", "success"), reads/4)
	})

	t.Run("copies wait for their delay", func(t *testing.T) {
		var primaryCalls, shadowCalls atomic.Int32
		cfg := testConfig()
		cfg.SampleRate = 0
		cfg.Amplification = 2
		cfg.AmplificationDelay = 200 * time.Millisecond
		p, cli := testProxy(t, counting(&primaryCalls, nil), counting(&shadowCalls, nil), cfg)

		_, err := cli.LabelNames(t.Context(), &client.LabelNamesRequest{})
		require.NoError(t, err)

		require.Eventually(t, func() bool { return copies(p, "primary", "success") == 1 && copies(p, "shadow", "success") == 1 }, 5*time.Second, time.Millisecond)
	})
}

func TestProxyOnlyShadowsThePodsBelowTheCount(t *testing.T) {
	for _, tc := range []struct {
		podIndex int
		shadowed bool
	}{{podIndex: 1, shadowed: true}, {podIndex: 2, shadowed: false}} {
		t.Run(fmt.Sprint(tc.podIndex), func(t *testing.T) {
			var primaryCalls, shadowCalls atomic.Int32
			count := func(calls *atomic.Int32) *testIngester {
				return &testIngester{labelNames: func(context.Context, *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
					calls.Inc()
					return &client.LabelNamesResponse{LabelNames: []string{"a"}}, nil
				}}
			}
			cfg := testConfig()
			cfg.Amplification = 2
			cfg.PodIndex, cfg.ShadowPodCount = tc.podIndex, 2
			p, cli := testProxy(t, count(&primaryCalls), count(&shadowCalls), cfg)

			_, err := cli.LabelNames(t.Context(), &client.LabelNamesRequest{})
			require.NoError(t, err)

			if tc.shadowed {
				awaitOutcome(t, p, "LabelNames", "match")
				require.Eventually(t, func() bool { return shadowCalls.Load() == 2 && primaryCalls.Load() == 2 }, 5*time.Second, time.Millisecond)
				return
			}
			// Nothing is sent after the primary's answer: no mirror, copy or comparison.
			require.Never(t, func() bool { return shadowCalls.Load() > 0 || primaryCalls.Load() > 1 }, 200*time.Millisecond, 10*time.Millisecond)
			require.Equal(t, float64(0), testutil.ToFloat64(p.comparisons.WithLabelValues("LabelNames", "shadow", "skipped")))
		})
	}
}

func TestConfigRejectsInvalidAmplificationAndPodCount(t *testing.T) {
	cfg := testConfig()
	cfg.Amplification = 0.5
	require.EqualError(t, cfg.Validate(), "amplification must be at least 1")
	cfg.Amplification = 2
	cfg.AmplificationDelay = -time.Second
	require.EqualError(t, cfg.Validate(), "amplification-delay must be nonnegative")
	cfg = testConfig()
	cfg.PodIndex, cfg.ShadowPodCount = -1, 25
	require.EqualError(t, cfg.Validate(), "shadow-pod-count must be nonnegative, with a pod-index when it's set")
}

func TestProxyLogsSlowResponses(t *testing.T) {
	delayed := func(delay time.Duration) *testIngester {
		return &testIngester{
			labelNames: func(context.Context, *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
				time.Sleep(delay)
				return &client.LabelNamesResponse{LabelNames: []string{"a"}}, nil
			},
			query: func(_ *client.QueryRequest, stream client.Ingester_QueryStreamServer) error {
				time.Sleep(delay)
				return stream.Send(&client.QueryStreamResponse{IsEndOfSeriesStream: true})
			},
		}
	}

	t.Run("a shadow slower than the threshold is logged", func(t *testing.T) {
		logs := &logBuffer{}
		cfg := testConfig()
		cfg.LogSlowResponseThreshold = 50 * time.Millisecond
		p, cli := testProxyWithLogger(t, delayed(0), delayed(200*time.Millisecond), cfg, log.NewLogfmtLogger(logs))

		_, err := cli.LabelNames(t.Context(), &client.LabelNamesRequest{})
		require.NoError(t, err)

		awaitOutcome(t, p, "LabelNames", "match")
		require.Eventually(t, func() bool {
			return strings.Contains(logs.String(), `msg="response time difference between backends exceeded threshold" method=LabelNames slowest_backend=shadow`)
		}, 5*time.Second, time.Millisecond, logs.String())
		require.Contains(t, logs.String(), "fastest_backend=primary")
	})

	t.Run("reads within the threshold aren't logged", func(t *testing.T) {
		logs := &logBuffer{}
		cfg := testConfig()
		cfg.LogSlowResponseThreshold = time.Second
		p, cli := testProxyWithLogger(t, delayed(0), delayed(20*time.Millisecond), cfg, log.NewLogfmtLogger(logs))

		_, err := cli.LabelNames(t.Context(), &client.LabelNamesRequest{})
		require.NoError(t, err)

		awaitOutcome(t, p, "LabelNames", "match")
		require.NotContains(t, logs.String(), "exceeded threshold")
	})

	t.Run("slow QueryStream logs have the tenant and the query", func(t *testing.T) {
		logs := &logBuffer{}
		cfg := testConfig()
		cfg.SampleRate = 0
		cfg.LogSlowResponseThreshold = 50 * time.Millisecond
		cfg.LogMismatchedQueries = true
		_, cli := testProxyWithLogger(t, delayed(0), delayed(200*time.Millisecond), cfg, log.NewLogfmtLogger(logs))

		ctx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("x-scope-orgid", "tenant-1"))
		s, err := cli.QueryStream(ctx, &client.QueryRequest{StartTimestampMs: 1000, EndTimestampMs: 2000})
		require.NoError(t, err)
		for {
			if _, err := s.Recv(); err != nil {
				require.ErrorIs(t, err, io.EOF)
				break
			}
		}

		require.Eventually(t, func() bool { return strings.Contains(logs.String(), "method=QueryStream slowest_backend=shadow") }, 5*time.Second, time.Millisecond, logs.String())
		require.Contains(t, logs.String(), "tenant_id=tenant-1")
		require.Contains(t, logs.String(), `start_timestamp_ms`)
	})
}

func TestProxySlowResponseLogsHaveTheRequestOfEveryRead(t *testing.T) {
	logs := &logBuffer{}
	cfg := testConfig()
	cfg.SampleRate = 0
	cfg.LogSlowResponseThreshold = 50 * time.Millisecond
	cfg.LogMismatchedQueries = true
	shadow := &testIngester{labelNames: func(context.Context, *client.LabelNamesRequest) (*client.LabelNamesResponse, error) {
		time.Sleep(200 * time.Millisecond)
		return &client.LabelNamesResponse{LabelNames: []string{"a"}}, nil
	}}
	_, cli := testProxyWithLogger(t, &testIngester{}, shadow, cfg, log.NewLogfmtLogger(logs))

	ctx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("x-scope-orgid", "tenant-1"))
	_, err := cli.LabelNames(ctx, &client.LabelNamesRequest{StartTimestampMs: 1000, EndTimestampMs: 2000, Limit: 7})
	require.NoError(t, err)

	require.Eventually(t, func() bool { return strings.Contains(logs.String(), "method=LabelNames slowest_backend=shadow") }, 5*time.Second, time.Millisecond, logs.String())
	require.Contains(t, logs.String(), "tenant_id=tenant-1")
	require.Contains(t, logs.String(), `limit`)
}

// Copies of a read are most of what a tee receives: at -amplification=4 with two shadows, 9 of 12 responses.
func BenchmarkProxyAmplifiedQueryStream(b *testing.B) {
	times := make([]int64, 120)
	for i := range times {
		times[i] = int64(i) * 15_000
	}
	frames := streamFrames(b, floatChunk(b, times, make([]float64, len(times))))
	backend := func() *testIngester {
		return &testIngester{query: func(_ *client.QueryRequest, stream client.Ingester_QueryStreamServer) error {
			for range 50 {
				for _, f := range frames {
					var msg client.QueryStreamResponse
					if err := msg.Unmarshal(f); err != nil {
						return err
					}
					if err := stream.Send(&msg); err != nil {
						return err
					}
				}
			}
			return nil
		}}
	}
	cfg := testConfig()
	cfg.SampleRate = 0
	cfg.Amplification = 4
	cfg.ShadowAddresses = []string{"shadow", "shadow2"}
	p, cli := testProxyWithLogger(b, backend(), backend(), cfg, log.NewNopLogger(), backend())
	b.ReportAllocs()
	for b.Loop() {
		s, err := cli.QueryStream(b.Context(), &client.QueryRequest{StartTimestampMs: 0, EndTimestampMs: times[len(times)-1]})
		require.NoError(b, err)
		for err == nil {
			_, err = s.Recv()
		}
		require.ErrorIs(b, err, io.EOF)
	}
	// Include the copies, which the caller doesn't wait for.
	want := float64(3 * b.N)
	require.Eventually(b, func() bool {
		return testutil.ToFloat64(p.copies.WithLabelValues("QueryStream", "shadow2", "success")) >= want
	}, time.Minute, time.Millisecond)
}
