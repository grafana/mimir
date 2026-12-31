// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/prometheus/common/model"

	"github.com/grafana/mimir/pkg/mimirpb"
)

// supplierFunc should return either a non-nil body or a non-nil error. The returned cleanup function can be nil.
// uncompressedBodySize is the size of the original request body before any conversion (e.g., RW2 to RW1, OTLP to Prometheus).
// It may be 0 if unknown.
type supplierFunc func() (req *mimirpb.WriteRequest, cleanup func(), uncompressedBodySize int, err error)

// Request represents a push request. It allows lazy body reading from the underlying http request
// and adding cleanup functions that should be called after the request has been handled.
type Request struct {
	// have a backing array to avoid extra allocations
	cleanupsArr [10]func()
	cleanups    []func()

	getRequest supplierFunc

	// httpRequest is the request that getRequest reads the body of, if any.
	httpRequest *http.Request
	maxBodySize int

	request         *mimirpb.WriteRequest
	err             error
	requestCleanup  func()
	requestReleased bool

	// pushProcessingSlot is held until the decoded request has been released. It's nil if the request isn't limited.
	pushProcessingSlot *pushProcessingSlot

	// group is the value of the configured `group` label for the customer metrics.
	group string

	// artificialDelay is the artificial delay for the request.
	// Negative values are treated as "not set".
	artificialDelay time.Duration

	contentLength int64

	// uncompressedBodySize is the uncompressed request body size (wire bytes before any conversion).
	// It may be 0 if unknown.
	uncompressedBodySize int

	// onInit is called after the supplier function completes in initWriteRequest.
	onInit func()

	// needsCleanup is set to true by WithCleanup's wrapper and is cleared when the
	// next PushFunc in the middleware chain is invoked. It allows WithCleanup to
	// decide whether it has to call CleanUp.
	needsCleanup bool

	// nameValidationSchemeOverride, when non-nil, overrides the tenant's name validation
	// scheme for this request. This is used by the OTLP handler to auto-upgrade the
	// validation scheme to UTF-8 when translation headers produce UTF-8 names.
	nameValidationSchemeOverride *model.ValidationScheme

	// readCompartment is the read compartment of all the series and metadata of the request. It is set
	// by prePushSplitByReadCompartmentMiddleware, also when the client request is not split because all
	// its data is in one read compartment. It should not be read when compartments are disabled.
	readCompartment int
}

func newRequest(p supplierFunc) *Request {
	r := &Request{
		getRequest:      p,
		artificialDelay: -1,
	}
	r.cleanups = r.cleanupsArr[:0]
	return r
}

// newHTTPRequest returns a request for a supplierFunc that reads the body of httpRequest.
func newHTTPRequest(httpRequest *http.Request, maxBodySize int, p supplierFunc) *Request {
	r := newRequest(p)
	r.contentLength = httpRequest.ContentLength
	r.httpRequest = httpRequest
	r.maxBodySize = maxBodySize
	return r
}

// bufferBody reads the HTTP body into memory, so that getRequest doesn't wait for the network. It does nothing if the body
// is already in memory, like with httpgrpc, or declared as too large, because most parsers then reject it without reading it.
func (r *Request) bufferBody() {
	if r.httpRequest == nil || r.httpRequest.Body == nil || r.httpRequest.ContentLength > int64(r.maxBodySize) {
		return
	}
	body := r.httpRequest.Body
	if _, ok := body.(interface{ BytesBuffer() *bytes.Buffer }); ok {
		return
	}

	buf := bytes.NewBuffer(make([]byte, 0, max(0, r.httpRequest.ContentLength)+bytes.MinRead))
	// The parsers need one more byte than the limit to see that the body is too large. They also need the read error,
	// because a body that was cut off could look complete.
	_, err := buf.ReadFrom(io.LimitReader(body, int64(r.maxBodySize)+1))
	if err == nil {
		err = io.EOF
	}
	r.httpRequest.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(buf, errReader{err}), body}
}

type errReader struct{ error }

func (r errReader) Read([]byte) (int, error) { return 0, r.error }

func NewParsedRequest(r *mimirpb.WriteRequest, uncompressedBodySize int) *Request {
	return newRequest(func() (*mimirpb.WriteRequest, func(), int, error) {
		return r, nil, uncompressedBodySize, nil
	})
}

// initWriteRequest initializes the write request by calling the supplier function.
// It is safe to call multiple times; the supplier is only invoked once.
func (r *Request) initWriteRequest() {
	if r.getRequest != nil {
		var cleanup func()
		r.request, cleanup, r.uncompressedBodySize, r.err = r.getRequest()
		r.getRequest = nil
		if r.request == nil && r.err == nil {
			r.err = fmt.Errorf("push.Request supplierFunc returned a nil body and a nil error, either should be non-nil")
		}
		if cleanup != nil {
			r.requestCleanup = cleanup
			r.AddCleanup(r.releaseWriteRequest)
		}
		if r.onInit != nil {
			r.onInit()
		}
	}
}

// WriteRequest returns request from supplier function. Function is only called once,
// and subsequent calls return the same value until the decoded request is released.
func (r *Request) WriteRequest() (*mimirpb.WriteRequest, error) {
	if r.requestReleased {
		return nil, fmt.Errorf("decoded write request has been released")
	}
	r.initWriteRequest()
	return r.request, r.err
}

// releaseWriteRequest releases decoded data without finishing admission accounting
// or other callbacks that must wait for backend completion.
func (r *Request) releaseWriteRequest() {
	if r.requestReleased {
		return
	}
	r.requestReleased = true
	cleanup := r.requestCleanup
	r.requestCleanup = nil
	if cleanup != nil {
		cleanup()
	}
	r.request = nil
	r.getRequest = nil
	r.pushProcessingSlot.addParts(-1)
}

// UncompressedBodySize returns the uncompressed request body size (wire bytes before any conversion).
// Returns 0 if unknown.
func (r *Request) UncompressedBodySize() int {
	r.initWriteRequest()
	return r.uncompressedBodySize
}

// AddCleanup adds a function that will be called once CleanUp is called. If f is nil, it will not be invoked.
func (r *Request) AddCleanup(f func()) {
	if f == nil {
		return
	}
	r.cleanups = append(r.cleanups, f)
}

// CleanUp calls all added cleanups in reverse order - the last added is the first invoked. CleanUp removes
// each called cleanup function from the list of cleanups. So subsequent calls to CleanUp will not invoke the same cleanup functions.
func (r *Request) CleanUp() {
	for i := len(r.cleanups) - 1; i >= 0; i-- {
		cleanup := r.cleanups[i]
		r.cleanups[i] = nil
		cleanup()
	}
	r.cleanups = r.cleanups[:0]
}
