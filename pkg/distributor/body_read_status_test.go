// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/httpgrpc"
	"github.com/grafana/dskit/user"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"

	"github.com/grafana/mimir/pkg/util/validation"
)

// errReader is an io.ReadCloser whose Read always fails with err, simulating
// a request body that cannot be read (client disconnect, read deadline, ...).
type errReader struct {
	err error
}

func (r errReader) Read([]byte) (int, error) { return 0, r.err }
func (r errReader) Close() error             { return nil }

// timeoutNetError is a net.Error reporting a timeout, as returned by the
// network stack when a connection read deadline expires.
type timeoutNetError struct{}

func (timeoutNetError) Error() string   { return "read tcp: i/o timeout" }
func (timeoutNetError) Timeout() bool   { return true }
func (timeoutNetError) Temporary() bool { return true }

// bufferedBody is a request body that is already fully buffered in memory,
// as supplied by httpgrpc.ToHTTPRequest for HTTP-over-gRPC requests. The
// embedded *bytes.Buffer also provides Bytes() []byte and Len() int.
type bufferedBody struct {
	*bytes.Buffer
}

func (b bufferedBody) Close() error               { return nil }
func (b bufferedBody) BytesBuffer() *bytes.Buffer { return b.Buffer }

// nilBufferedBody implements BytesBuffer() but returns nil, so it is not an
// already-buffered body and must still be tracked.
type nilBufferedBody struct {
	io.ReadCloser
}

func (nilBufferedBody) BytesBuffer() *bytes.Buffer { return nil }

// TestTrackRequestBody checks that an already-buffered body is left
// untouched (no tracker), preserving both the BytesBuffer() fast path
// util.ParseProtoReader relies on and the Bytes()/Len() interface the zstd
// decoder uses for synchronous DecodeAll, while a plain body is wrapped for
// read-error tracking and must not gain the BytesBuffer() interface (the
// fast path would then receive a nil buffer).
func TestTrackRequestBody(t *testing.T) {
	buffer := bytes.NewBufferString("payload")
	body := bufferedBody{Buffer: buffer}
	req := httptest.NewRequest(http.MethodPost, "http://localhost/", body)
	assert.Nil(t, trackRequestBody(req), "already-buffered body must not be tracked")
	assert.Equal(t, io.ReadCloser(body), req.Body, "already-buffered body must be left untouched")

	buffered, ok := req.Body.(interface{ BytesBuffer() *bytes.Buffer })
	require.True(t, ok, "buffered body must keep the BytesBuffer() interface")
	assert.Same(t, buffer, buffered.BytesBuffer())

	byter, ok := req.Body.(interface {
		Bytes() []byte
		Len() int
	})
	require.True(t, ok, "buffered body must keep the Bytes()/Len() interface used by the zstd decoder")
	assert.Equal(t, []byte("payload"), byter.Bytes())
	assert.Equal(t, len("payload"), byter.Len())

	nilBuffered := httptest.NewRequest(http.MethodPost, "http://localhost/", nilBufferedBody{ReadCloser: io.NopCloser(bytes.NewReader([]byte("payload")))})
	assert.NotNil(t, trackRequestBody(nilBuffered), "a body whose BytesBuffer() is nil must still be tracked")

	plain := httptest.NewRequest(http.MethodPost, "http://localhost/", errReader{err: syscall.ECONNRESET})
	tracker := trackRequestBody(plain)
	require.NotNil(t, tracker)
	_, ok = plain.Body.(interface{ BytesBuffer() *bytes.Buffer })
	assert.False(t, ok, "tracked plain body must not gain the BytesBuffer() interface")

	_, err := io.ReadAll(plain.Body)
	require.ErrorIs(t, err, syscall.ECONNRESET)
	assert.ErrorIs(t, tracker.readErr(), syscall.ECONNRESET)

	assert.Nil(t, trackRequestBody(&http.Request{}), "a request without a body must not be tracked")
}

func canceledContext(parent context.Context) context.Context {
	ctx, cancel := context.WithCancel(parent)
	cancel()
	return ctx
}

func expiredContext(t *testing.T, parent context.Context) context.Context {
	t.Helper()
	ctx, cancel := context.WithDeadline(parent, time.Now().Add(-time.Second))
	t.Cleanup(cancel)
	<-ctx.Done()
	require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
	return ctx
}

// trackerWithReadErr returns a bodyReadTracker that has recorded err as a
// body-read failure.
func trackerWithReadErr(err error) *bodyReadTracker {
	tracker := &bodyReadTracker{body: errReader{err: err}}
	_, _ = tracker.Read(make([]byte, 1))
	return tracker
}

// trackerWithoutReadErr returns a bodyReadTracker whose body was read to a
// clean EOF: the payload was received in full.
func trackerWithoutReadErr() *bodyReadTracker {
	tracker := &bodyReadTracker{body: io.NopCloser(bytes.NewReader([]byte("payload")))}
	_, _ = io.ReadAll(tracker)
	return tracker
}

func TestWrapParserError(t *testing.T) {
	tests := []struct {
		name           string
		ctx            context.Context
		err            error
		bodyTracker    *bodyReadTracker
		expectedStatus int
		// unchanged means wrapParserError must return err as-is.
		unchanged bool
		// expectedIs, when set, must remain matchable via errors.Is on the
		// wrapped error: classification must not flatten the error chain,
		// and a 499 must carry context.Canceled even when it was inferred.
		expectedIs error
		// expectedNotIs, when set, must not be matchable via errors.Is.
		expectedNotIs error
	}{
		// The body read itself failed: classification is gated on the
		// recorded read error and, failing that, the request context state.
		{
			name:           "body read failed with context.Canceled maps to 499 with context.Canceled in the chain",
			err:            errors.New("read body: stream error"),
			bodyTracker:    trackerWithReadErr(context.Canceled),
			expectedStatus: statusClientClosedRequest,
			expectedIs:     context.Canceled,
		},
		{
			name:           "body read failed with wrapped context.Canceled maps to 499",
			err:            fmt.Errorf("read body: %w", io.ErrUnexpectedEOF),
			bodyTracker:    trackerWithReadErr(fmt.Errorf("read tcp: %w", context.Canceled)),
			expectedStatus: statusClientClosedRequest,
			expectedIs:     context.Canceled,
		},
		{
			name:           "body read timed out maps to 408 ahead of canceled request context",
			ctx:            canceledContext(t.Context()),
			err:            errors.New("read body: i/o timeout"),
			bodyTracker:    trackerWithReadErr(timeoutNetError{}),
			expectedStatus: http.StatusRequestTimeout,
			expectedNotIs:  context.Canceled,
		},
		{
			name:           "body read OS deadline exceeded maps to 408 ahead of canceled request context",
			ctx:            canceledContext(t.Context()),
			err:            errors.New("read body: i/o timeout"),
			bodyTracker:    trackerWithReadErr(os.ErrDeadlineExceeded),
			expectedStatus: http.StatusRequestTimeout,
			// The parser error does not contain the deadline (a decoder
			// may have flattened it), so the recorded read error must
			// stay matchable in the chain.
			expectedIs:    os.ErrDeadlineExceeded,
			expectedNotIs: context.Canceled,
		},
		{
			name:           "body read context deadline exceeded maps to 408",
			err:            errors.New("read body: context deadline exceeded"),
			bodyTracker:    trackerWithReadErr(context.DeadlineExceeded),
			expectedStatus: http.StatusRequestTimeout,
			expectedIs:     context.DeadlineExceeded,
		},
		{
			name:           "disconnect during body read with canceled request context maps to 499 with context.Canceled in the chain",
			ctx:            canceledContext(t.Context()),
			err:            fmt.Errorf("read body: %w", io.ErrUnexpectedEOF),
			bodyTracker:    trackerWithReadErr(io.ErrUnexpectedEOF),
			expectedStatus: statusClientClosedRequest,
			expectedIs:     context.Canceled,
		},
		{
			name:           "connection reset during body read with canceled request context maps to 499",
			ctx:            canceledContext(t.Context()),
			err:            fmt.Errorf("read body: %w", syscall.ECONNRESET),
			bodyTracker:    trackerWithReadErr(syscall.ECONNRESET),
			expectedStatus: statusClientClosedRequest,
			expectedIs:     context.Canceled,
		},
		{
			name:           "unknown body read error with expired request context maps to 408",
			ctx:            expiredContext(t, t.Context()),
			err:            errors.New("stream error: stream ID 1; CANCEL"),
			bodyTracker:    trackerWithReadErr(errors.New("stream error: stream ID 1; CANCEL")),
			expectedStatus: http.StatusRequestTimeout,
		},
		{
			name:           "unknown body read error without context cancellation or expiry maps to 400",
			err:            errors.New("stream error: stream ID 1; CANCEL"),
			bodyTracker:    trackerWithReadErr(errors.New("stream error: stream ID 1; CANCEL")),
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "error already carrying an HTTP status is returned unchanged even when the body read failed",
			err:            httpgrpc.Error(http.StatusRequestEntityTooLarge, "request too large"),
			bodyTracker:    trackerWithReadErr(context.Canceled),
			expectedStatus: http.StatusRequestEntityTooLarge,
			unchanged:      true,
		},

		// The body was received in full: post-read failures must not be
		// reclassified from the request context state, and post-read
		// cancellations/deadlines keep their existing handling.
		{
			name:        "post-read context.Canceled is returned unchanged",
			err:         fmt.Errorf("convert: %w", context.Canceled),
			bodyTracker: trackerWithoutReadErr(),
			unchanged:   true,
			expectedIs:  context.Canceled,
		},
		{
			name:        "post-read context.DeadlineExceeded is returned unchanged, not 408",
			err:         fmt.Errorf("middleware: %w", context.DeadlineExceeded),
			bodyTracker: trackerWithoutReadErr(),
			unchanged:   true,
			expectedIs:  context.DeadlineExceeded,
		},
		{
			name:           "post-read network timeout maps to 400, not 408",
			err:            fmt.Errorf("middleware: %w", timeoutNetError{}),
			bodyTracker:    trackerWithoutReadErr(),
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "malformed payload with canceled request context still maps to 400",
			ctx:            canceledContext(t.Context()),
			err:            errors.New("decompress snappy: corrupt input"),
			bodyTracker:    trackerWithoutReadErr(),
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "unexpected EOF from decoding a fully received body with canceled request context still maps to 400",
			ctx:            canceledContext(t.Context()),
			err:            fmt.Errorf("decompress gzip: %w", io.ErrUnexpectedEOF),
			bodyTracker:    trackerWithoutReadErr(),
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "unexpected EOF from decoding a fully received body with expired request context still maps to 400",
			ctx:            expiredContext(t, t.Context()),
			err:            fmt.Errorf("decompress zstd: %w", io.ErrUnexpectedEOF),
			bodyTracker:    trackerWithoutReadErr(),
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "malformed payload with expired request context still maps to 400",
			ctx:            expiredContext(t, t.Context()),
			err:            errors.New("proto: cannot parse invalid wire-format data"),
			bodyTracker:    trackerWithoutReadErr(),
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "already-buffered body (nil tracker) malformed payload with canceled request context still maps to 400",
			ctx:            canceledContext(t.Context()),
			err:            errors.New("decompress snappy: corrupt input"),
			bodyTracker:    nil,
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:        "already-buffered body (nil tracker) post-read context.DeadlineExceeded is returned unchanged",
			err:         context.DeadlineExceeded,
			bodyTracker: nil,
			unchanged:   true,
			expectedIs:  context.DeadlineExceeded,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := tt.ctx
			if ctx == nil {
				ctx = t.Context()
			}
			wrapped := wrapParserError(ctx, tt.err, tt.bodyTracker)
			require.Error(t, wrapped)

			if tt.unchanged {
				assert.Equal(t, tt.err, wrapped, "error must be returned unchanged")
			} else if resp, ok := httpgrpc.HTTPResponseFromError(wrapped); ok {
				assert.Equal(t, tt.expectedStatus, int(resp.Code))
			} else {
				var bodyErr requestBodyError
				require.ErrorAs(t, wrapped, &bodyErr)
				assert.Equal(t, tt.expectedStatus, bodyErr.HTTPStatusCode())
				assert.Equal(t, tt.err.Error(), wrapped.Error(), "classification must not change the error message")
			}

			if tt.expectedIs != nil {
				assert.ErrorIs(t, wrapped, tt.expectedIs)
			}
			if tt.expectedNotIs != nil {
				assert.NotErrorIs(t, wrapped, tt.expectedNotIs)
			}
		})
	}

	assert.NoError(t, wrapParserError(t.Context(), nil, trackerWithReadErr(context.Canceled)))
	assert.NoError(t, wrapParserError(t.Context(), nil, trackerWithoutReadErr()))
	assert.NoError(t, wrapParserError(t.Context(), nil, nil))
}

type bodyReadHandlerCase struct {
	name        string
	handler     http.Handler
	contentType string
	malformed   []byte
}

// bodyReadHandlerCases returns the remote-write, OTLP (protobuf and JSON)
// and Influx handlers, all sharing the given logger.
func bodyReadHandlerCases(t *testing.T, logger log.Logger) []bodyReadHandlerCase {
	t.Helper()
	return []bodyReadHandlerCase{
		{
			name:        "remote write",
			handler:     Handler(100000, nil, nil, false, false, validation.MockDefaultOverrides(), RetryConfig{}, readBodyPushFunc(t), nil, logger),
			contentType: "application/x-protobuf",
			malformed:   []byte("invalid"),
		},
		{
			name:        "OTLP protobuf",
			handler:     OTLPHandler(100000, nil, nil, false, otlpLimitsMock{}, nil, nil, RetryConfig{}, nil, readBodyPushFunc(t), nil, nil, logger),
			contentType: pbContentType,
			malformed:   []byte("invalid"),
		},
		{
			name:        "OTLP JSON",
			handler:     OTLPHandler(100000, nil, nil, false, otlpLimitsMock{}, nil, nil, RetryConfig{}, nil, readBodyPushFunc(t), nil, nil, logger),
			contentType: jsonContentType,
			malformed:   []byte("invalid"),
		},
		{
			name:        "Influx",
			handler:     InfluxHandler(1<<20, nil, nil, RetryConfig{}, readBodyPushFunc(t), nil, logger),
			contentType: "",
			malformed:   []byte("measurement,t1=v1 f1= 1465839830100400200"),
		},
	}
}

func newBodyReadRequest(t *testing.T, body io.ReadCloser, contentType string) *http.Request {
	t.Helper()
	const tenantID = "test"
	req := httptest.NewRequest(http.MethodPost, "http://localhost/", body)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	req.Header.Set("X-Scope-OrgID", tenantID)
	return req.WithContext(user.InjectOrgID(t.Context(), tenantID))
}

// TestHandlers_BodyReadErrorStatus checks that the remote-write, OTLP and
// Influx handlers classify request-body read failures consistently: a
// canceled request is a 499, a body that cannot be read in time is a 408,
// and a malformed payload stays a 400.
func TestHandlers_BodyReadErrorStatus(t *testing.T) {
	for _, h := range bodyReadHandlerCases(t, log.NewNopLogger()) {
		t.Run(h.name, func(t *testing.T) {
			t.Run("canceled body read returns 499", func(t *testing.T) {
				resp := httptest.NewRecorder()
				h.handler.ServeHTTP(resp, newBodyReadRequest(t, errReader{err: fmt.Errorf("read body: %w", context.Canceled)}, h.contentType))
				assert.Equal(t, statusClientClosedRequest, resp.Code)
			})

			t.Run("timed out body read returns 408", func(t *testing.T) {
				resp := httptest.NewRecorder()
				h.handler.ServeHTTP(resp, newBodyReadRequest(t, errReader{err: fmt.Errorf("read body: %w", os.ErrDeadlineExceeded)}, h.contentType))
				assert.Equal(t, http.StatusRequestTimeout, resp.Code)
			})

			t.Run("malformed payload returns 400", func(t *testing.T) {
				resp := httptest.NewRecorder()
				h.handler.ServeHTTP(resp, newBodyReadRequest(t, io.NopCloser(bytes.NewReader(h.malformed)), h.contentType))
				assert.Equal(t, http.StatusBadRequest, resp.Code)
			})

			t.Run("malformed payload with canceled request context returns 400", func(t *testing.T) {
				req := newBodyReadRequest(t, io.NopCloser(bytes.NewReader(h.malformed)), h.contentType)
				resp := httptest.NewRecorder()
				h.handler.ServeHTTP(resp, req.WithContext(canceledContext(req.Context())))
				assert.Equal(t, http.StatusBadRequest, resp.Code)
			})

			t.Run("malformed payload with expired request context returns 400", func(t *testing.T) {
				req := newBodyReadRequest(t, io.NopCloser(bytes.NewReader(h.malformed)), h.contentType)
				resp := httptest.NewRecorder()
				h.handler.ServeHTTP(resp, req.WithContext(expiredContext(t, req.Context())))
				assert.Equal(t, http.StatusBadRequest, resp.Code)
			})

			t.Run("disconnect during body read with canceled request context returns 499", func(t *testing.T) {
				req := newBodyReadRequest(t, errReader{err: fmt.Errorf("read body: %w", io.ErrUnexpectedEOF)}, h.contentType)
				resp := httptest.NewRecorder()
				h.handler.ServeHTTP(resp, req.WithContext(canceledContext(req.Context())))
				assert.Equal(t, statusClientClosedRequest, resp.Code)
			})

			// An HTTP/2 stream reset makes the body reader return an
			// http2.StreamError, whose type cannot be enumerated. The
			// failure recorded at the body-read boundary must still
			// classify by request context state.
			t.Run("unknown body read error with canceled request context returns 499", func(t *testing.T) {
				req := newBodyReadRequest(t, errReader{err: errors.New("stream error: stream ID 1; CANCEL")}, h.contentType)
				resp := httptest.NewRecorder()
				h.handler.ServeHTTP(resp, req.WithContext(canceledContext(req.Context())))
				assert.Equal(t, statusClientClosedRequest, resp.Code)
			})

			t.Run("unknown body read error with expired request context returns 408", func(t *testing.T) {
				req := newBodyReadRequest(t, errReader{err: errors.New("stream error: stream ID 1; CANCEL")}, h.contentType)
				resp := httptest.NewRecorder()
				h.handler.ServeHTTP(resp, req.WithContext(expiredContext(t, req.Context())))
				assert.Equal(t, http.StatusRequestTimeout, resp.Code)
			})

			t.Run("unknown body read error without context cancellation returns 400", func(t *testing.T) {
				resp := httptest.NewRecorder()
				h.handler.ServeHTTP(resp, newBodyReadRequest(t, errReader{err: errors.New("stream error: stream ID 1; CANCEL")}, h.contentType))
				assert.Equal(t, http.StatusBadRequest, resp.Code)
			})
		})
	}
}

// TestHandlers_ContextInferred499Logging checks that a 499 inferred from the
// request context (the parser error itself does not contain
// context.Canceled) takes each handler's existing cancellation logging path:
// a level=warn "push request canceled" log, not the main error path with
// insight=true.
func TestHandlers_ContextInferred499Logging(t *testing.T) {
	cases := bodyReadHandlerCases(t, log.NewNopLogger())
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var logs bytes.Buffer
			h := bodyReadHandlerCases(t, log.NewLogfmtLogger(&logs))[i]

			req := newBodyReadRequest(t, errReader{err: io.ErrUnexpectedEOF}, h.contentType)
			resp := httptest.NewRecorder()
			h.handler.ServeHTTP(resp, req.WithContext(canceledContext(req.Context())))

			assert.Equal(t, statusClientClosedRequest, resp.Code)
			assert.Contains(t, logs.String(), "level=warn")
			assert.Contains(t, logs.String(), `msg="push request canceled"`)
			assert.NotContains(t, logs.String(), "insight=true")
			assert.NotContains(t, logs.String(), "detected an error while ingesting")
			if h.name != "Influx" {
				// The Influx parser logs every parse failure at
				// level=error before classification (pre-existing);
				// the other handlers must not log this at all.
				assert.NotContains(t, logs.String(), "level=error")
			}
		})
	}
}

// TestOTLPHandler_PushMiddlewareError checks that an error returned by an
// OTLPPushMiddleware, which runs after the body has been read in full, is
// not reclassified as a body-read timeout: a post-read
// context.DeadlineExceeded keeps its existing 503 handling (408 is
// non-retryable for OTLP clients) and a timed-out net.Error stays 400.
func TestOTLPHandler_PushMiddlewareError(t *testing.T) {
	for _, tt := range []struct {
		name           string
		err            error
		expectedStatus int
	}{
		{
			name:           "context.DeadlineExceeded returns 503, not 408",
			err:            context.DeadlineExceeded,
			expectedStatus: http.StatusServiceUnavailable,
		},
		{
			name:           "timed out net.Error returns 400, not 408",
			err:            timeoutNetError{},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "context.Canceled returns 499",
			err:            context.Canceled,
			expectedStatus: statusClientClosedRequest,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			middleware := func(context.Context, *pmetricotlp.ExportRequest) error {
				return tt.err
			}
			handler := OTLPHandler(100000, nil, nil, false, otlpLimitsMock{}, nil, nil, RetryConfig{}, []OTLPPushMiddleware{middleware}, readBodyPushFunc(t), nil, nil, log.NewNopLogger())

			req := createOTLPProtoRequest(t, pmetricotlp.NewExportRequest(), "")
			req = req.WithContext(user.InjectOrgID(t.Context(), "test"))
			resp := httptest.NewRecorder()
			handler.ServeHTTP(resp, req)

			assert.Equal(t, tt.expectedStatus, resp.Code)
			assert.NotEqual(t, http.StatusRequestTimeout, resp.Code)
		})
	}
}

// TestHandlers_TruncatedGzipStatus checks that a gzip payload received in
// full but with a truncated trailer is a malformed payload (400), even when
// the request context is canceled or expired: the body read records no
// failure, so the decompression io.ErrUnexpectedEOF must not be
// reclassified as a body-read failure.
func TestHandlers_TruncatedGzipStatus(t *testing.T) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	_, err := gz.Write([]byte("measurement,t1=v1 f1=1 1465839830100400200"))
	require.NoError(t, err)
	require.NoError(t, gz.Close())
	truncated := buf.Bytes()[:buf.Len()-4] // Cut the gzip trailer (CRC + size).

	handlers := []struct {
		name        string
		handler     http.Handler
		contentType string
	}{
		{
			name:        "OTLP protobuf",
			handler:     OTLPHandler(100000, nil, nil, false, otlpLimitsMock{}, nil, nil, RetryConfig{}, nil, readBodyPushFunc(t), nil, nil, log.NewNopLogger()),
			contentType: pbContentType,
		},
		{
			name:        "OTLP JSON",
			handler:     OTLPHandler(100000, nil, nil, false, otlpLimitsMock{}, nil, nil, RetryConfig{}, nil, readBodyPushFunc(t), nil, nil, log.NewNopLogger()),
			contentType: jsonContentType,
		},
		{
			name:    "Influx",
			handler: InfluxHandler(1<<20, nil, nil, RetryConfig{}, readBodyPushFunc(t), nil, log.NewNopLogger()),
		},
	}

	for _, h := range handlers {
		for _, tc := range []struct {
			name string
			ctx  func(*testing.T, context.Context) context.Context
		}{
			{"canceled request context", func(_ *testing.T, ctx context.Context) context.Context {
				return canceledContext(ctx)
			}},
			{"expired request context", func(t *testing.T, ctx context.Context) context.Context {
				return expiredContext(t, ctx)
			}},
		} {
			t.Run(h.name+" with "+tc.name+" returns 400", func(t *testing.T) {
				req := newBodyReadRequest(t, io.NopCloser(bytes.NewReader(truncated)), h.contentType)
				req.Header.Set("Content-Encoding", "gzip")
				resp := httptest.NewRecorder()
				h.handler.ServeHTTP(resp, req.WithContext(tc.ctx(t, req.Context())))
				assert.Equal(t, http.StatusBadRequest, resp.Code)
			})
		}
	}
}

// TestOTLPHandler_MalformedZstdWithTrailingBytesStatus checks that a
// malformed zstd payload with trailing bytes in the body stays 400 under a
// canceled or expired request context. A corrupt compressed block returns
// io.ErrUnexpectedEOF from the decoder's internal block decoding while
// bytes remain in the body, but the body itself was received without a
// transport failure, so it must not be reclassified as 499/408.
func TestOTLPHandler_MalformedZstdWithTrailingBytesStatus(t *testing.T) {
	var buf bytes.Buffer
	zw, err := zstd.NewWriter(&buf)
	require.NoError(t, err)
	_, err = zw.Write(bytes.Repeat([]byte("hello world, this is a test payload for zstd compression. "), 20))
	require.NoError(t, err)
	require.NoError(t, zw.Close())

	corrupted := append([]byte{}, buf.Bytes()...)
	require.Greater(t, len(corrupted), 24)
	corrupted[24] ^= 0xff // Corrupt a compressed block.
	corrupted = append(corrupted, []byte("trailing-bytes")...)

	handlers := []struct {
		name        string
		contentType string
	}{
		{name: "OTLP protobuf", contentType: pbContentType},
		{name: "OTLP JSON", contentType: jsonContentType},
	}

	for _, h := range handlers {
		for _, tc := range []struct {
			name string
			ctx  func(*testing.T, context.Context) context.Context
		}{
			{"canceled request context", func(_ *testing.T, ctx context.Context) context.Context {
				return canceledContext(ctx)
			}},
			{"expired request context", func(t *testing.T, ctx context.Context) context.Context {
				return expiredContext(t, ctx)
			}},
		} {
			t.Run(h.name+" with "+tc.name+" returns 400", func(t *testing.T) {
				handler := OTLPHandler(100000, nil, nil, false, otlpLimitsMock{}, nil, nil, RetryConfig{}, nil, readBodyPushFunc(t), nil, nil, log.NewNopLogger())
				req := newBodyReadRequest(t, io.NopCloser(bytes.NewReader(corrupted)), h.contentType)
				req.Header.Set("Content-Encoding", "zstd")
				resp := httptest.NewRecorder()
				handler.ServeHTTP(resp, req.WithContext(tc.ctx(t, req.Context())))
				assert.Equal(t, http.StatusBadRequest, resp.Code)
			})
		}
	}
}

// TestOTLPHandler_ZstdDisconnectReturns499 is a regression test for a zstd
// OTLP disconnect before any body bytes arrive: the zstd decoder treats
// io.ErrUnexpectedEOF on the first frame byte as clean EOF and an empty
// protobuf message is valid, so decoding "succeeds" even though the body
// read failed. The recorded read failure must still be classified (499
// with a canceled request context), not answered 200.
func TestOTLPHandler_ZstdDisconnectReturns499(t *testing.T) {
	handler := OTLPHandler(100000, nil, nil, false, otlpLimitsMock{}, nil, nil, RetryConfig{}, nil, readBodyPushFunc(t), nil, nil, log.NewNopLogger())

	req := newBodyReadRequest(t, errReader{err: io.ErrUnexpectedEOF}, pbContentType)
	req.Header.Set("Content-Encoding", "zstd")
	req.ContentLength = 100
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req.WithContext(canceledContext(req.Context())))

	assert.Equal(t, statusClientClosedRequest, resp.Code)
}

// TestHandlers_RestoreOriginalBody checks that the bodyReadTracker wrapper
// is scoped to parsing: after ServeHTTP returns, r.Body is the original
// body again, so callers that reuse the request (e.g. benchmarks resetting
// a reusable reader) do not observe the tracker.
func TestHandlers_RestoreOriginalBody(t *testing.T) {
	for _, h := range bodyReadHandlerCases(t, log.NewNopLogger()) {
		t.Run(h.name, func(t *testing.T) {
			body := io.NopCloser(bytes.NewReader(h.malformed))
			req := newBodyReadRequest(t, body, h.contentType)
			resp := httptest.NewRecorder()
			h.handler.ServeHTTP(resp, req)
			assert.Equal(t, body, req.Body, "original request body must be restored after ServeHTTP")
		})
	}
}

// TestHandler_HTTP2StreamResetReturns499 is a regression test for an HTTP/2
// client stream reset mid-body: the reset cancels the request context, but
// the body reader returns an http2.StreamError, whose type cannot be
// enumerated. The handler must still reply 499, not 400. The client cannot
// observe the response on a reset stream, so the status code is captured
// server-side.
func TestHandler_HTTP2StreamResetReturns499(t *testing.T) {
	const tenantID = "test"

	handler := Handler(100000, nil, nil, false, false, validation.MockDefaultOverrides(), RetryConfig{}, readBodyPushFunc(t), nil, log.NewNopLogger())

	var (
		mu         sync.Mutex
		statusCode int
		protoMajor int
	)
	entered := make(chan struct{})
	finished := make(chan struct{})
	var enteredOnce sync.Once
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		protoMajor = r.ProtoMajor
		mu.Unlock()
		enteredOnce.Do(func() { close(entered) })
		defer close(finished)
		ctx := user.InjectOrgID(r.Context(), tenantID)
		handler.ServeHTTP(&statusCapturingResponseWriter{ResponseWriter: w, statusCode: &statusCode, mu: &mu}, r.WithContext(ctx))
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	bodyReader, bodyWriter := io.Pipe()
	ctx, cancel := context.WithCancel(t.Context())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL, bodyReader)
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("X-Scope-OrgID", tenantID)

	clientErr := make(chan error, 1)
	go func() {
		resp, err := srv.Client().Do(req)
		if err == nil {
			resp.Body.Close()
		}
		clientErr <- err
	}()

	// Send a partial body, then reset the stream by canceling the client
	// request while the handler is still reading the body.
	_, err = bodyWriter.Write([]byte("partial"))
	require.NoError(t, err)
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("handler was not entered")
	}
	cancel()
	// Do not close bodyWriter yet: a clean EOF would let the client finish
	// the stream with END_STREAM instead of resetting it.
	defer bodyWriter.Close()

	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		t.Fatal("handler did not finish after stream reset")
	}
	assert.Error(t, <-clientErr)

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, 2, protoMajor, "request must use HTTP/2")
	assert.Equal(t, statusClientClosedRequest, statusCode)
}

// statusCapturingResponseWriter records the status code passed to
// WriteHeader, for responses the client cannot observe (stream reset).
type statusCapturingResponseWriter struct {
	http.ResponseWriter
	statusCode *int
	mu         *sync.Mutex
}

func (w *statusCapturingResponseWriter) WriteHeader(statusCode int) {
	w.mu.Lock()
	*w.statusCode = statusCode
	w.mu.Unlock()
	w.ResponseWriter.WriteHeader(statusCode)
}
