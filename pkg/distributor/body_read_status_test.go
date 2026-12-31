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
	"syscall"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/httpgrpc"
	"github.com/grafana/dskit/user"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/util"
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

func canceledContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func expiredContext() context.Context {
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	return ctx
}

func TestWrapParserError(t *testing.T) {
	tests := []struct {
		name           string
		ctx            context.Context
		err            error
		expectedStatus int
		// expectedIs, when set, must remain matchable via errors.Is on the
		// wrapped error: classification must not flatten the error chain.
		expectedIs error
	}{
		{
			name:           "canceled request maps to 499",
			err:            fmt.Errorf("read body: %w", context.Canceled),
			expectedStatus: statusClientClosedRequest,
			expectedIs:     context.Canceled,
		},
		{
			name:           "context deadline exceeded maps to 408",
			err:            fmt.Errorf("read body: %w", context.DeadlineExceeded),
			expectedStatus: http.StatusRequestTimeout,
			expectedIs:     context.DeadlineExceeded,
		},
		{
			name:           "OS read deadline exceeded maps to 408",
			err:            fmt.Errorf("read body: %w", os.ErrDeadlineExceeded),
			expectedStatus: http.StatusRequestTimeout,
			expectedIs:     os.ErrDeadlineExceeded,
		},
		{
			name:           "network timeout maps to 408",
			err:            fmt.Errorf("read body: %w", timeoutNetError{}),
			expectedStatus: http.StatusRequestTimeout,
		},
		{
			name:           "client disconnect surfacing as unexpected EOF with canceled request context maps to 499",
			ctx:            canceledContext(),
			err:            fmt.Errorf("read body: %w", io.ErrUnexpectedEOF),
			expectedStatus: statusClientClosedRequest,
			expectedIs:     io.ErrUnexpectedEOF,
		},
		{
			name:           "connection reset with canceled request context maps to 499",
			ctx:            canceledContext(),
			err:            fmt.Errorf("read body: %w", syscall.ECONNRESET),
			expectedStatus: statusClientClosedRequest,
			expectedIs:     syscall.ECONNRESET,
		},
		{
			name:           "unexpected EOF with expired request context maps to 408",
			ctx:            expiredContext(),
			err:            fmt.Errorf("read body: %w", io.ErrUnexpectedEOF),
			expectedStatus: http.StatusRequestTimeout,
			expectedIs:     io.ErrUnexpectedEOF,
		},
		{
			name:           "malformed payload maps to 400",
			err:            errors.New("decompress snappy: corrupt input"),
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "malformed payload with canceled request context still maps to 400",
			ctx:            canceledContext(),
			err:            errors.New("decompress snappy: corrupt input"),
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "malformed payload with expired request context still maps to 400",
			ctx:            expiredContext(),
			err:            errors.New("proto: cannot parse invalid wire-format data"),
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "unexpected EOF from decoding maps to 400, not 408",
			err:            io.ErrUnexpectedEOF,
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "truncated proto message with canceled request context still maps to 400",
			ctx:            canceledContext(),
			err:            util.UnmarshalError{Err: io.ErrUnexpectedEOF},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "truncated proto message with expired request context still maps to 400",
			ctx:            expiredContext(),
			err:            util.UnmarshalError{Err: io.ErrUnexpectedEOF},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "truncated gzip trailer with canceled request context still maps to 400",
			ctx:            canceledContext(),
			err:            util.DecompressError{Err: fmt.Errorf("decompress gzip: %w", io.ErrUnexpectedEOF)},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "truncated gzip trailer with expired request context still maps to 400",
			ctx:            expiredContext(),
			err:            util.DecompressError{Err: fmt.Errorf("decompress gzip: %w", io.ErrUnexpectedEOF)},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "error already carrying an HTTP status is returned unchanged",
			err:            httpgrpc.Error(http.StatusUnsupportedMediaType, "unsupported content type"),
			expectedStatus: http.StatusUnsupportedMediaType,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := tt.ctx
			if ctx == nil {
				ctx = context.Background()
			}
			wrapped := wrapParserError(ctx, tt.err)
			require.Error(t, wrapped)

			if resp, ok := httpgrpc.HTTPResponseFromError(wrapped); ok {
				assert.Equal(t, tt.expectedStatus, int(resp.Code))
			} else {
				var bodyErr requestBodyError
				require.ErrorAs(t, wrapped, &bodyErr)
				assert.Equal(t, tt.expectedStatus, bodyErr.HTTPStatusCode())
			}

			if tt.expectedIs != nil {
				assert.ErrorIs(t, wrapped, tt.expectedIs)
			}
		})
	}

	assert.NoError(t, wrapParserError(context.Background(), nil))
}

// TestHandlers_BodyReadErrorStatus checks that the remote-write, OTLP and
// Influx handlers classify request-body read failures consistently: a
// canceled request is a 499, a body that cannot be read in time is a 408,
// and a malformed payload stays a 400.
func TestHandlers_BodyReadErrorStatus(t *testing.T) {
	const tenantID = "test"

	newRequest := func(body io.ReadCloser, contentType string) *http.Request {
		req := httptest.NewRequest(http.MethodPost, "http://localhost/", body)
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		req.Header.Set("X-Scope-OrgID", tenantID)
		return req.WithContext(user.InjectOrgID(context.Background(), tenantID))
	}

	handlers := []struct {
		name        string
		handler     http.Handler
		contentType string
		malformed   []byte
	}{
		{
			name:        "remote write",
			handler:     Handler(100000, nil, nil, false, false, validation.MockDefaultOverrides(), RetryConfig{}, readBodyPushFunc(t), nil, log.NewNopLogger()),
			contentType: "application/x-protobuf",
			malformed:   []byte("invalid"),
		},
		{
			name:        "OTLP protobuf",
			handler:     OTLPHandler(100000, nil, nil, false, otlpLimitsMock{}, nil, nil, RetryConfig{}, nil, readBodyPushFunc(t), nil, nil, log.NewNopLogger()),
			contentType: pbContentType,
			malformed:   []byte("invalid"),
		},
		{
			name:        "OTLP JSON",
			handler:     OTLPHandler(100000, nil, nil, false, otlpLimitsMock{}, nil, nil, RetryConfig{}, nil, readBodyPushFunc(t), nil, nil, log.NewNopLogger()),
			contentType: jsonContentType,
			malformed:   []byte("invalid"),
		},
		{
			name:        "Influx",
			handler:     InfluxHandler(1<<20, nil, nil, RetryConfig{}, readBodyPushFunc(t), nil, log.NewNopLogger()),
			contentType: "",
			malformed:   []byte("measurement,t1=v1 f1= 1465839830100400200"),
		},
	}

	for _, h := range handlers {
		t.Run(h.name, func(t *testing.T) {
			t.Run("canceled body read returns 499", func(t *testing.T) {
				resp := httptest.NewRecorder()
				h.handler.ServeHTTP(resp, newRequest(errReader{err: fmt.Errorf("read body: %w", context.Canceled)}, h.contentType))
				assert.Equal(t, statusClientClosedRequest, resp.Code)
			})

			t.Run("timed out body read returns 408", func(t *testing.T) {
				resp := httptest.NewRecorder()
				h.handler.ServeHTTP(resp, newRequest(errReader{err: fmt.Errorf("read body: %w", os.ErrDeadlineExceeded)}, h.contentType))
				assert.Equal(t, http.StatusRequestTimeout, resp.Code)
			})

			t.Run("malformed payload returns 400", func(t *testing.T) {
				resp := httptest.NewRecorder()
				h.handler.ServeHTTP(resp, newRequest(io.NopCloser(bytes.NewReader(h.malformed)), h.contentType))
				assert.Equal(t, http.StatusBadRequest, resp.Code)
			})

			t.Run("malformed payload with canceled request context returns 400", func(t *testing.T) {
				req := newRequest(io.NopCloser(bytes.NewReader(h.malformed)), h.contentType)
				ctx, cancel := context.WithCancel(req.Context())
				cancel()
				resp := httptest.NewRecorder()
				h.handler.ServeHTTP(resp, req.WithContext(ctx))
				assert.Equal(t, http.StatusBadRequest, resp.Code)
			})

			t.Run("malformed payload with expired request context returns 400", func(t *testing.T) {
				req := newRequest(io.NopCloser(bytes.NewReader(h.malformed)), h.contentType)
				ctx, cancel := context.WithDeadline(req.Context(), time.Now().Add(-time.Second))
				defer cancel()
				resp := httptest.NewRecorder()
				h.handler.ServeHTTP(resp, req.WithContext(ctx))
				assert.Equal(t, http.StatusBadRequest, resp.Code)
			})

			t.Run("disconnect during body read with canceled request context returns 499", func(t *testing.T) {
				req := newRequest(errReader{err: fmt.Errorf("read body: %w", io.ErrUnexpectedEOF)}, h.contentType)
				ctx, cancel := context.WithCancel(req.Context())
				cancel()
				resp := httptest.NewRecorder()
				h.handler.ServeHTTP(resp, req.WithContext(ctx))
				assert.Equal(t, statusClientClosedRequest, resp.Code)
			})
		})
	}
}

// TestHandlers_TruncatedGzipStatus checks that a gzip payload received in
// full but with a truncated trailer is a malformed payload (400), even when
// the request context is canceled or expired: the decompression
// io.ErrUnexpectedEOF must not be reclassified as a body-read failure.
func TestHandlers_TruncatedGzipStatus(t *testing.T) {
	const tenantID = "test"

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
			ctx  func(context.Context) context.Context
		}{
			{"canceled request context", func(ctx context.Context) context.Context {
				ctx, cancel := context.WithCancel(ctx)
				cancel()
				return ctx
			}},
			{"expired request context", func(ctx context.Context) context.Context {
				ctx, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
				t.Cleanup(cancel)
				return ctx
			}},
		} {
			t.Run(h.name+" with "+tc.name+" returns 400", func(t *testing.T) {
				req := httptest.NewRequest(http.MethodPost, "http://localhost/", io.NopCloser(bytes.NewReader(truncated)))
				if h.contentType != "" {
					req.Header.Set("Content-Type", h.contentType)
				}
				req.Header.Set("Content-Encoding", "gzip")
				req.Header.Set("X-Scope-OrgID", tenantID)
				ctx := tc.ctx(user.InjectOrgID(context.Background(), tenantID))
				resp := httptest.NewRecorder()
				h.handler.ServeHTTP(resp, req.WithContext(ctx))
				assert.Equal(t, http.StatusBadRequest, resp.Code)
			})
		}
	}
}
