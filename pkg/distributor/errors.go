// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"syscall"

	"github.com/gogo/status"
	"github.com/grafana/dskit/grpcutil"
	"github.com/grafana/dskit/httpgrpc"
	"github.com/grafana/dskit/services"
	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/ingest"
	"github.com/grafana/mimir/pkg/util"
	"github.com/grafana/mimir/pkg/util/globalerror"
	"github.com/grafana/mimir/pkg/util/validation"
)

const (
	deadlineExceededWrapMessage     = "exceeded configured distributor remote timeout"
	failedPushingToIngesterMessage  = "failed pushing to ingester"
	failedPushingToPartitionMessage = "failed pushing to partitions"
)

var (
	errMissingRequestState                  = fmt.Errorf("context does not contain a request state")
	errReactiveLimiterPermitAlreadyAcquired = fmt.Errorf("reactive limiter permit already acquired")

	tooManyClustersMsgFormat = globalerror.TooManyHAClusters.MessageWithPerTenantLimitConfig(
		"the write request has been rejected because the maximum number of high-availability (HA) clusters has been reached for this tenant (limit: %d)",
		validation.HATrackerMaxClustersFlag,
	)

	ingestionRateLimitedMsgFormat = globalerror.IngestionRateLimited.MessageWithPerTenantLimitConfig(
		"the request has been rejected because the tenant exceeded the ingestion rate limit, set to %v items/s with a maximum allowed burst of %d. This limit is applied on the total number of samples, exemplars and metadata received across all distributors",
		validation.IngestionRateFlag,
		validation.IngestionBurstSizeFlag,
	)

	ingestionBurstSizeLimitedMsgFormat = globalerror.IngestionRateLimited.MessageWithPerTenantLimitConfig(
		"the request has been rejected because the tenant exceeded the ingestion burst size limit, set to %d, with %d items. This limit is applied on the total number of samples, exemplars and metadata received across all distributors",
		validation.IngestionBurstSizeFlag,
	)

	requestRateLimitedMsgFormat = globalerror.RequestRateLimited.MessageWithPerTenantLimitConfig(
		"the request has been rejected because the tenant exceeded the request rate limit, set to %v requests/s across all distributors with a maximum allowed burst of %d",
		validation.RequestRateFlag,
		validation.RequestBurstSizeFlag,
	)

	activeSeriesLimitedMsgFormat = globalerror.MaxActiveSeries.MessageWithPerTenantLimitConfig(
		"the request has been rejected because the tenant exceeded the active series limit. %d series were rejected from this request of a total of %d",
		validation.MaxActiveSeriesPerUserFlag,
	)

	activeSeriesLimitedInReadCompartmentsMsgFormat = globalerror.MaxActiveSeries.MessageWithPerTenantLimitConfig(
		"the request has been rejected because the tenant exceeded the active series limit in one or more read compartments. %d series were rejected from this request of a total of %d",
		validation.MaxActiveSeriesPerUserFlag,
	)

	tenantMetadataTooLongMsgFormat = globalerror.TenantMetadataTooLong.Message(
		"the request has been rejected because the tenant metadata is %d bytes long, but it can be at most %d bytes long when read compartments are enabled",
	)
)

// Error is a marker interface for the errors returned by distributor.
type Error interface {
	// Cause returns the cause of the error.
	Cause() mimirpb.ErrorCause
	// IsSoft returns whether it's a soft type of error (didn't halt ingestion).
	IsSoft() bool
}

// ErrorWithHTTPStatusCode is an optional interface that errors can implement
// to override the default HTTP status code derived from the error cause.
type ErrorWithHTTPStatusCode interface {
	HTTPStatusCode() int
}

// requestBodyError wraps an error encountered while reading or parsing the
// request body, carrying the HTTP status code the handler should reply with.
// Unlike httpgrpc.Error it preserves the wrapped error chain, so callers can
// still match the underlying cause (for example context.Canceled) with
// errors.Is/errors.As.
type requestBodyError struct {
	err        error
	statusCode int
}

func (e requestBodyError) Error() string {
	return e.err.Error()
}

func (e requestBodyError) Unwrap() error {
	return e.err
}

func (e requestBodyError) HTTPStatusCode() int {
	return e.statusCode
}

var _ ErrorWithHTTPStatusCode = requestBodyError{}

// bodyReadTracker wraps a request body and records the first non-EOF error
// returned by reading it. It marks failures at the body-read boundary, where
// the transport error type cannot be enumerated reliably: for example, an
// HTTP/2 client stream reset cancels the request context but makes the body
// reader return an http2.StreamError, which matches none of the error types
// in isBodyReadError (and the standard library's http2 error type is not
// importable). wrapParserError consults the tracker instead of relying only
// on that allowlist.
type bodyReadTracker struct {
	body io.ReadCloser
	// err is the first non-EOF error returned by Read, if any.
	err error
}

func (t *bodyReadTracker) Read(p []byte) (int, error) {
	n, err := t.body.Read(p)
	if err != nil && err != io.EOF && t.err == nil {
		t.err = err
	}
	return n, err
}

func (t *bodyReadTracker) Close() error {
	return t.body.Close()
}

// bufferedBodyReadTracker is a bodyReadTracker for a body that is already
// fully buffered in memory, as supplied by httpgrpc.ToHTTPRequest for
// HTTP-over-gRPC requests. It preserves the BytesBuffer() interface that
// util.ParseProtoReader uses to reuse the buffered payload instead of
// copying it into another request buffer.
type bufferedBodyReadTracker struct {
	*bodyReadTracker
	buffer *bytes.Buffer
}

func (t bufferedBodyReadTracker) BytesBuffer() *bytes.Buffer {
	return t.buffer
}

// trackRequestBody replaces r.Body with a bodyReadTracker and returns it, so
// the handler can pass it to wrapParserError once the parser has run. A body
// that is already fully buffered keeps its BytesBuffer() fast path (see
// bufferedBodyReadTracker); a plain body must not gain that interface, as
// the fast path would then receive a nil buffer.
func trackRequestBody(r *http.Request) *bodyReadTracker {
	if r.Body == nil {
		return nil
	}
	tracker := &bodyReadTracker{body: r.Body}
	if buffered, ok := r.Body.(interface{ BytesBuffer() *bytes.Buffer }); ok {
		if buffer := buffered.BytesBuffer(); buffer != nil {
			r.Body = bufferedBodyReadTracker{bodyReadTracker: tracker, buffer: buffer}
			return tracker
		}
	}
	r.Body = tracker
	return tracker
}

// wrapParserError classifies an error returned by a request parser (remote
// write, OTLP or Influx) into the HTTP status code the handler should reply
// with:
//
//   - errors that already carry an HTTP status code (httpgrpc) are returned
//     unchanged;
//   - a canceled request maps to 499 Client Closed Request, matching how
//     the handlers already treat cancellation after parsing;
//   - a request body that could not be read in time (context deadline, OS
//     deadline or a network timeout) maps to 408 Request Timeout: the client
//     did not finish sending the request within the time the server was
//     willing to wait, which is distinct from a malformed payload;
//   - everything else (malformed payload, decompression or decoding errors)
//     maps to 400 Bad Request, as before.
//
// The error itself is classified first. The request context state is only
// consulted when the failure happened while reading the body: either the
// body tracker recorded a read error (see bodyReadTracker), or the error
// looks like a body-read (transport) failure. A client disconnect during a
// body read often surfaces only as a connection error or unexpected EOF in
// the chain, while the request context is already canceled. A decoding or
// conversion error must not be masked by a context that happened to be
// canceled or expire after the body was read, so malformed payloads stay
// 400 even then: a fully read body records no tracker error.
//
// Cancellation and timeout errors keep their error chain (see
// requestBodyError) instead of being flattened into an httpgrpc error.
func wrapParserError(ctx context.Context, err error, bodyTracker *bodyReadTracker) error {
	if err == nil {
		return nil
	}
	if _, ok := httpgrpc.HTTPResponseFromError(err); ok {
		return err
	}
	// A proto unmarshal failure, or a decompression failure on a body that
	// was received in full, means the payload is malformed: always 400,
	// even if it wraps io.ErrUnexpectedEOF (a truncated message or gzip
	// trailer) and the request context is already done.
	var unmarshalErr util.UnmarshalError
	var decompressErr util.DecompressError
	if errors.As(err, &unmarshalErr) || errors.As(err, &decompressErr) {
		return httpgrpc.Error(http.StatusBadRequest, err.Error())
	}
	// A read error recorded at the body boundary is a body-read failure
	// even when the parser error chain no longer contains it (a
	// decompressor may flatten it) or its type is not in isBodyReadError
	// (an HTTP/2 stream reset). Classify from the recorded error too.
	var bodyReadErr error
	if bodyTracker != nil {
		bodyReadErr = bodyTracker.err
	}
	bodyReadFailed := bodyReadErr != nil || isBodyReadError(err)
	switch {
	case errors.Is(err, context.Canceled) || errors.Is(bodyReadErr, context.Canceled):
		return requestBodyError{err: err, statusCode: statusClientClosedRequest}
	case isRequestTimeoutError(err) || isRequestTimeoutError(bodyReadErr):
		return requestBodyError{err: err, statusCode: http.StatusRequestTimeout}
	case bodyReadFailed && errors.Is(ctx.Err(), context.Canceled):
		return requestBodyError{err: err, statusCode: statusClientClosedRequest}
	case bodyReadFailed && errors.Is(ctx.Err(), context.DeadlineExceeded):
		return requestBodyError{err: err, statusCode: http.StatusRequestTimeout}
	default:
		return httpgrpc.Error(http.StatusBadRequest, err.Error())
	}
}

// isBodyReadError reports whether err looks like a failure to read the
// request body from the connection (client disconnect, reset connection,
// truncated stream), as opposed to a failure to decode or convert a body
// that was fully read. It complements bodyReadTracker for callers that did
// not track the body: only for body-read failures may the request context
// state decide between 499 and 408 in wrapParserError.
func isBodyReadError(err error) bool {
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		return true
	}
	if errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNABORTED) || errors.Is(err, syscall.EPIPE) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}

// isRequestTimeoutError reports whether err was caused by a deadline or
// timeout while reading the request body. This covers the request context
// deadline, the connection read deadline surfaced by the HTTP server
// (os.ErrDeadlineExceeded) and any network error reporting a timeout.
func isRequestTimeoutError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

// replicasDidNotMatchError is an error stating that replicas do not match.
type replicasDidNotMatchError struct {
	replica, elected string
}

// newReplicasDidNotMatchError creates a replicasDidNotMatchError error with the given parameters.
func newReplicasDidNotMatchError(replica, elected string) replicasDidNotMatchError {
	return replicasDidNotMatchError{
		replica: replica,
		elected: elected,
	}
}

func (e replicasDidNotMatchError) Error() string {
	return fmt.Sprintf("replicas did not match, rejecting sample: replica=%s, elected=%s", e.replica, e.elected)
}

func (e replicasDidNotMatchError) Cause() mimirpb.ErrorCause {
	return mimirpb.ERROR_CAUSE_REPLICAS_DID_NOT_MATCH
}

func (e replicasDidNotMatchError) IsSoft() bool {
	return false
}

// Ensure that replicasDidNotMatchError implements Error.
var _ Error = replicasDidNotMatchError{}

// tooManyClustersError is an error stating that there are too many HA clusters.
type tooManyClustersError struct {
	limit int
}

// newTooManyClustersError creates a tooManyClustersError error containing the given error message.
func newTooManyClustersError(limit int) tooManyClustersError {
	return tooManyClustersError{
		limit: limit,
	}
}

func (e tooManyClustersError) Error() string {
	return fmt.Sprintf(tooManyClustersMsgFormat, e.limit)
}

func (e tooManyClustersError) Cause() mimirpb.ErrorCause {
	return mimirpb.ERROR_CAUSE_TOO_MANY_CLUSTERS
}

func (e tooManyClustersError) IsSoft() bool {
	return false
}

// Ensure that tooManyClustersError implements Error.
var _ Error = tooManyClustersError{}

// validationError is an error, used to represent all validation errors from the validation package.
type validationError struct {
	error
	rejectedSamples int64
	soft            bool
}

// newValidationError wraps the given error into a validationError error.
func newValidationError(err error) validationError {
	return validationError{error: err}
}

// newSoftValidationError wraps the given error as a partial rejection: Some samples
// were rejected by distributor-level validation while the rest of the request was
// successfully pushed.
func newSoftValidationError(err error, rejectedSamples int64) validationError {
	return validationError{error: err, rejectedSamples: rejectedSamples, soft: true}
}

func (e validationError) Cause() mimirpb.ErrorCause {
	return mimirpb.ERROR_CAUSE_BAD_DATA
}

func (e validationError) Unwrap() error {
	return e.error
}

func (e validationError) IsSoft() bool {
	return e.soft
}

// Ensure that validationError implements Error.
var _ Error = validationError{}

// newTenantMetadataTooLongError returns a validationError for tenant metadata that leaves no room for
// the read compartment key-value pair.
func newTenantMetadataTooLongError(length, limit int) validationError {
	return newValidationError(fmt.Errorf(tenantMetadataTooLongMsgFormat, length, limit))
}

type reactiveLimiterExceededError struct {
	error
}

func newReactiveLimiterExceededError(err error) reactiveLimiterExceededError {
	return reactiveLimiterExceededError{err}
}

func (e reactiveLimiterExceededError) Cause() mimirpb.ErrorCause {
	return mimirpb.ERROR_CAUSE_INSTANCE_LIMIT
}

func (e reactiveLimiterExceededError) IsSoft() bool {
	return false
}

var _ Error = reactiveLimiterExceededError{}

func newActiveSeriesLimitedError(totalSeriesInThisRequest, rejectedSeriesFromThisRequest, httpStatusCode int, rejectedSamples int64) activeSeriesLimitedError {
	return activeSeriesLimitedError{
		totalSeriesInThisRequest:      totalSeriesInThisRequest,
		rejectedSeriesFromThisRequest: rejectedSeriesFromThisRequest,
		httpStatusCode:                httpStatusCode,
		rejectedSamples:               rejectedSamples,
	}
}

func newActiveSeriesLimitedInReadCompartmentsError(totalSeriesInThisRequest, rejectedSeriesFromThisRequest, httpStatusCode int, rejectedSamples int64) activeSeriesLimitedError {
	return activeSeriesLimitedError{
		totalSeriesInThisRequest:      totalSeriesInThisRequest,
		rejectedSeriesFromThisRequest: rejectedSeriesFromThisRequest,
		inReadCompartments:            true,
		httpStatusCode:                httpStatusCode,
		rejectedSamples:               rejectedSamples,
	}
}

type activeSeriesLimitedError struct {
	totalSeriesInThisRequest      int
	rejectedSeriesFromThisRequest int
	inReadCompartments            bool
	httpStatusCode                int
	rejectedSamples               int64
}

func (e activeSeriesLimitedError) Error() string {
	if e.inReadCompartments {
		return fmt.Sprintf(activeSeriesLimitedInReadCompartmentsMsgFormat, e.rejectedSeriesFromThisRequest, e.totalSeriesInThisRequest)
	}
	return fmt.Sprintf(activeSeriesLimitedMsgFormat, e.rejectedSeriesFromThisRequest, e.totalSeriesInThisRequest)
}

func (e activeSeriesLimitedError) Cause() mimirpb.ErrorCause {
	return mimirpb.ERROR_CAUSE_ACTIVE_SERIES_LIMITED
}

func (e activeSeriesLimitedError) IsSoft() bool {
	return e.rejectedSeriesFromThisRequest > 0 && e.rejectedSeriesFromThisRequest < e.totalSeriesInThisRequest
}

func (e activeSeriesLimitedError) HTTPStatusCode() int {
	return e.httpStatusCode
}

// Ensure that activeSeriesLimitedError implements Error and ErrorWithHTTPStatusCode.
var _ Error = activeSeriesLimitedError{}
var _ ErrorWithHTTPStatusCode = activeSeriesLimitedError{}

// ingestionRateLimitedError is an error used to represent the ingestion rate limited error.
type ingestionRateLimitedError struct {
	limit float64
	burst int
}

// newIngestionRateLimitedError creates an ingestionRateLimitedError error containing the given rate and burst size limits.
func newIngestionRateLimitedError(limit float64, burst int) ingestionRateLimitedError {
	return ingestionRateLimitedError{
		limit: limit,
		burst: burst,
	}
}

func (e ingestionRateLimitedError) Error() string {
	return fmt.Sprintf(ingestionRateLimitedMsgFormat, e.limit, e.burst)
}

func (e ingestionRateLimitedError) Cause() mimirpb.ErrorCause {
	return mimirpb.ERROR_CAUSE_INGESTION_RATE_LIMITED
}

func (e ingestionRateLimitedError) IsSoft() bool {
	return false
}

// Ensure that ingestionRateLimitedError implements Error.
var _ Error = ingestionRateLimitedError{}

// ingestionBurstSizeLimitedError represents the ingestion burst size limited error.
type ingestionBurstSizeLimitedError struct {
	burst int
	items int
}

// newIngestionBurstSizeLimitedError creates an ingestionBurstSizeLimitedError error containing the given burst size limit and number of items.
func newIngestionBurstSizeLimitedError(burst, items int) ingestionBurstSizeLimitedError {
	return ingestionBurstSizeLimitedError{
		burst: burst,
		items: items,
	}
}

func (e ingestionBurstSizeLimitedError) Error() string {
	return fmt.Sprintf(ingestionBurstSizeLimitedMsgFormat, e.burst, e.items)
}

func (e ingestionBurstSizeLimitedError) Cause() mimirpb.ErrorCause {
	return mimirpb.ERROR_CAUSE_INGESTION_RATE_LIMITED
}

func (e ingestionBurstSizeLimitedError) IsSoft() bool {
	return false
}

// Ensure that ingestionBurstSizeLimitedError implements Error.
var _ Error = ingestionBurstSizeLimitedError{}

// requestRateLimitedError is an error used to represent the request rate limited error.
type requestRateLimitedError struct {
	limit float64
	burst int
}

// newRequestRateLimitedError creates a requestRateLimitedError error containing the given error message.
func newRequestRateLimitedError(limit float64, burst int) requestRateLimitedError {
	return requestRateLimitedError{
		limit: limit,
		burst: burst,
	}
}

func (e requestRateLimitedError) Error() string {
	return fmt.Sprintf(requestRateLimitedMsgFormat, e.limit, e.burst)
}

func (e requestRateLimitedError) Cause() mimirpb.ErrorCause {
	return mimirpb.ERROR_CAUSE_REQUEST_RATE_LIMITED
}

func (e requestRateLimitedError) IsSoft() bool {
	return false
}

// Ensure that requestRateLimitedError implements Error.
var _ Error = requestRateLimitedError{}

// ingesterPushError is an error used to represent a failed attempt to push to the ingester.
type ingesterPushError struct {
	message         string
	cause           mimirpb.ErrorCause
	soft            bool
	rejectedSamples int64
}

// newIngesterPushError creates an ingesterPushError error representing the given status object.
func newIngesterPushError(stat *status.Status, ingesterID string) ingesterPushError {
	errorCause := mimirpb.ERROR_CAUSE_UNKNOWN
	softErr := false
	var rejectedSamples int64
	details := stat.Details()
	if len(details) == 1 {
		if errorDetails, ok := details[0].(*mimirpb.ErrorDetails); ok {
			errorCause = errorDetails.GetCause()
			softErr = errorDetails.GetSoft()
			rejectedSamples = errorDetails.GetRejectedSamples()
		}
	}
	message := fmt.Sprintf("%s %s: %s", failedPushingToIngesterMessage, ingesterID, stat.Message())
	return ingesterPushError{
		message:         message,
		cause:           errorCause,
		soft:            softErr,
		rejectedSamples: rejectedSamples,
	}
}

func (e ingesterPushError) Error() string {
	return e.message
}

func (e ingesterPushError) Cause() mimirpb.ErrorCause {
	return e.cause
}

func (e ingesterPushError) IsSoft() bool {
	return e.soft
}

// Ensure that ingesterPushError implements Error.
var _ Error = ingesterPushError{}

// partitionPushError is an error to represent a failed attempt to write to a partition.
type partitionPushError struct {
	err   error
	cause mimirpb.ErrorCause
}

func newPartitionPushError(err error, cause mimirpb.ErrorCause) partitionPushError {
	return partitionPushError{
		err:   err,
		cause: cause,
	}
}

func (e partitionPushError) Error() string {
	return e.err.Error()
}

func (e partitionPushError) Cause() mimirpb.ErrorCause {
	return e.cause
}

func (e partitionPushError) IsSoft() bool {
	return false
}

func (e partitionPushError) Unwrap() error {
	return e.err
}

// Ensure that partitionPushError implements Error.
var _ Error = partitionPushError{}

// toErrorWithGRPCStatus converts the given error into an appropriate gRPC error.
func toErrorWithGRPCStatus(pushErr error) error {
	var (
		distributorErr Error
		errDetails     *mimirpb.ErrorDetails
		errCode        = codes.Internal
	)
	if errors.As(pushErr, &distributorErr) {
		errDetails = &mimirpb.ErrorDetails{Cause: distributorErr.Cause()}
		errCode = errorCauseToGRPCStatusCode(distributorErr.Cause())
	}
	return globalerror.WrapErrorWithGRPCStatus(pushErr, errCode, errDetails).Err()
}

func errorCauseToGRPCStatusCode(errCause mimirpb.ErrorCause) codes.Code {
	switch errCause {
	case mimirpb.ERROR_CAUSE_BAD_DATA:
		return codes.InvalidArgument
	case mimirpb.ERROR_CAUSE_TENANT_LIMIT:
		return codes.FailedPrecondition
	case mimirpb.ERROR_CAUSE_INGESTION_RATE_LIMITED, mimirpb.ERROR_CAUSE_REQUEST_RATE_LIMITED, mimirpb.ERROR_CAUSE_ACTIVE_SERIES_LIMITED:
		return codes.ResourceExhausted
	case mimirpb.ERROR_CAUSE_REPLICAS_DID_NOT_MATCH:
		return codes.AlreadyExists
	case mimirpb.ERROR_CAUSE_TOO_MANY_CLUSTERS:
		return codes.FailedPrecondition
	case mimirpb.ERROR_CAUSE_CIRCUIT_BREAKER_OPEN, mimirpb.ERROR_CAUSE_INSTANCE_LIMIT:
		return codes.Unavailable
	case mimirpb.ERROR_CAUSE_METHOD_NOT_ALLOWED:
		return codes.Unimplemented
	}
	return codes.Internal
}

func errorCauseToHTTPStatusCode(errCause mimirpb.ErrorCause) int {
	switch errCause {
	case mimirpb.ERROR_CAUSE_BAD_DATA:
		return http.StatusBadRequest
	case mimirpb.ERROR_CAUSE_TENANT_LIMIT:
		return http.StatusBadRequest
	case mimirpb.ERROR_CAUSE_INGESTION_RATE_LIMITED, mimirpb.ERROR_CAUSE_REQUEST_RATE_LIMITED, mimirpb.ERROR_CAUSE_ACTIVE_SERIES_LIMITED:
		// Return a 429 to tell the client it is going too fast.
		// Client may discard the data or slow down and re-send.
		// Prometheus v2.26 added a remote-write option 'retry_on_http_429'.
		return http.StatusTooManyRequests
	case mimirpb.ERROR_CAUSE_REPLICAS_DID_NOT_MATCH:
		return http.StatusAccepted
	case mimirpb.ERROR_CAUSE_TOO_MANY_CLUSTERS:
		return http.StatusBadRequest
	case mimirpb.ERROR_CAUSE_TSDB_UNAVAILABLE:
		return http.StatusServiceUnavailable
	case mimirpb.ERROR_CAUSE_CIRCUIT_BREAKER_OPEN, mimirpb.ERROR_CAUSE_INSTANCE_LIMIT:
		return http.StatusServiceUnavailable
	case mimirpb.ERROR_CAUSE_METHOD_NOT_ALLOWED:
		// Return a 501 (and not 405) to explicitly signal a misconfiguration and to possibly track that amongst other 5xx errors.
		return http.StatusNotImplemented

	default:
		return http.StatusInternalServerError
	}
}

func wrapIngesterPushError(err error, ingesterID string) error {
	if err == nil {
		return nil
	}

	stat, ok := grpcutil.ErrorToStatus(err)
	if !ok {
		return errors.Wrap(err, fmt.Sprintf("%s %s", failedPushingToIngesterMessage, ingesterID))
	}
	statusCode := stat.Code()
	if util.IsHTTPStatusCode(statusCode) {
		// This code is needed for backwards compatibility, since ingesters may still return errors
		// created by httpgrpc.Errorf(). If pushErr is one of those errors, we just propagate it.
		// Wrap HTTP gRPC error with more explanatory message.
		return httpgrpc.Errorf(int(statusCode), "%s %s: %s", failedPushingToIngesterMessage, ingesterID, stat.Message())
	}

	return newIngesterPushError(stat, ingesterID)
}

func wrapPartitionsPushError(err error) error {
	if err == nil {
		return nil
	}

	err = errors.Wrap(err, failedPushingToPartitionMessage)

	cause := mimirpb.ERROR_CAUSE_UNKNOWN
	if errors.Is(err, ingest.ErrWriteRequestDataItemTooLarge) {
		cause = mimirpb.ERROR_CAUSE_BAD_DATA
	}

	return newPartitionPushError(err, cause)
}

func wrapDeadlineExceededPushError(err error) error {
	if err != nil && errors.Is(err, context.DeadlineExceeded) {
		return errors.Wrap(err, deadlineExceededWrapMessage)
	}

	return err
}

func isIngestionClientError(err error) bool {
	var ingesterPushErr ingesterPushError
	if errors.As(err, &ingesterPushErr) {
		return ingesterPushErr.Cause() == mimirpb.ERROR_CAUSE_BAD_DATA
	}

	var partitionPushErr partitionPushError
	if errors.As(err, &partitionPushErr) {
		return partitionPushErr.Cause() == mimirpb.ERROR_CAUSE_BAD_DATA
	}

	// This code is needed for backwards compatibility, since ingesters may still return errors with HTTP status
	// code created by httpgrpc.Errorf(). If err is one of those errors, we treat 4xx errors as client errors.
	if code := grpcutil.ErrorToStatusCode(err); code/100 == 4 {
		return true
	}

	return false
}

type unavailableError struct {
	state services.State
}

var _ Error = unavailableError{}

func newUnavailableError(state services.State) unavailableError {
	return unavailableError{state: state}
}

func (e unavailableError) Error() string {
	return fmt.Sprintf("distributor is unavailable (current state: %s)", e.state.String())
}

func (e unavailableError) Cause() mimirpb.ErrorCause {
	return mimirpb.ERROR_CAUSE_SERVICE_UNAVAILABLE
}

func (e unavailableError) IsSoft() bool {
	return false
}
