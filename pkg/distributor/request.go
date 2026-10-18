// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"fmt"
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

	request         *mimirpb.WriteRequest
	err             error
	requestCleanup  func()
	requestReleased bool

	// group is the value of the configured `group` label for the customer metrics.
	group string

	// artificialDelay is the artificial delay for the request.
	// Negative values are treated as "not set".
	artificialDelay time.Duration

	contentLength int64

	// contentLengthDecoded is true if contentLength is the already-decoded size of the request,
	// so no decompression estimate is needed when checking it against inflight bytes limits.
	contentLengthDecoded bool

	// uncompressedBodySize is the uncompressed request body size (wire bytes before any conversion).
	// It may be 0 if unknown.
	uncompressedBodySize int

	// onInit is called after the supplier function completes in initWriteRequest.
	onInit func()

	// needsCleanup is set to true by WithCleanup's wrapper and is cleared when the
	// next PushFunc in the middleware chain is invoked. It allows WithCleanup to
	// decide whether it has to call CleanUp.
	needsCleanup bool

	// cleanupOwnedByBackend is set by sendWriteRequestToBackends, right before the request is handed to the backends,
	// which then call CleanUp (and release the decoded request) after they've finished with it, possibly after the push
	// returns. From then on nobody else may call CleanUp, not even after a panic, because the backends may still be
	// reading the decoded request.
	cleanupOwnedByBackend bool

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
