// SPDX-License-Identifier: AGPL-3.0-only

package grpctee

import (
	"errors"
	"fmt"
	"time"
)

// InboundCallCanceledErr marks that the server stream was canceled or timed out.
type InboundCallCanceledErr struct {
	cause error
}

func (e InboundCallCanceledErr) Error() string {
	return fmt.Sprintf("inbound call was canceled or timed out: %v", e.cause)
}

func (e InboundCallCanceledErr) Unwrap() error { return e.cause }

// Is matches any InboundCallCanceledErr, regardless of `cause` value.
// Allows callers to use errors.Is on any InboundCallCanceledErr value.
func (InboundCallCanceledErr) Is(target error) bool {
	var e InboundCallCanceledErr
	ok := errors.As(target, &e)
	return ok
}

// InboundCallRecvErr marks that the receive side of the server stream failed
// to receive a request frame from the inbound caller, with a non-EOF error.
type InboundCallRecvErr struct {
	cause error
}

func (e InboundCallRecvErr) Error() string {
	return fmt.Sprintf("failed to receive request frame from inbound caller: %v", e.cause)
}

func (e InboundCallRecvErr) Unwrap() error { return e.cause }

// Is matches any InboundCallRecvErr, regardless of `cause` value.
// Allow callers to use errors.Is on any InboundCallRecvErr value.
func (InboundCallRecvErr) Is(target error) bool {
	var e InboundCallRecvErr
	ok := errors.As(target, &e)
	return ok
}

// PrimaryBackendSendErr marks that the gRPC tee failed to send a request frame to the primary backend.
type PrimaryBackendSendErr struct {
	cause error
}

func (e PrimaryBackendSendErr) Error() string {
	return fmt.Sprintf("failed to send request frame to primary backend: %v", e.cause)
}

func (e PrimaryBackendSendErr) Unwrap() error { return e.cause }

// SecondaryBackendSendErr marks that the gRPC tee failed to send a request frame to the secondary backend.
type SecondaryBackendSendErr struct {
	cause error
}

func (e SecondaryBackendSendErr) Error() string {
	return fmt.Sprintf("failed to send request frame to secondary backend: %v", e.cause)
}

func (e SecondaryBackendSendErr) Unwrap() error { return e.cause }

// SecondaryBackendRecvErr marks that the gRPC tee failed to receive a response frame from the secondary backend.
type SecondaryBackendRecvErr struct {
	cause error
}

func (e SecondaryBackendRecvErr) Error() string {
	return fmt.Sprintf("failed to receive request frame from secondary backend: %v", e.cause)
}

func (e SecondaryBackendRecvErr) Unwrap() error { return e.cause }

// SecondaryReqBufferFullErr marks that the secondary backend failed to keep up with receiving request frames.
type SecondaryReqBufferFullErr struct {
	queueCap int
}

func (e SecondaryReqBufferFullErr) Error() string {
	return fmt.Sprintf("secondary request frame buffer is full at capacity: %d", e.queueCap)
}

// Is matches any SecondaryReqBufferFullErr, regardless of `queueCap` value.
// Allows callers to use errors.Is on any SecondaryReqBufferFullErr value.
func (SecondaryReqBufferFullErr) Is(target error) bool {
	var e SecondaryReqBufferFullErr
	ok := errors.As(target, &e)
	return ok
}

// SecondaryDrainTimeoutErr marks a secondary call which did not finish
// within the secondary drain timeout after the primary call ended.
type SecondaryDrainTimeoutErr struct {
	timeout time.Duration
}

func (e SecondaryDrainTimeoutErr) Error() string {
	return fmt.Sprintf("secondary call did not finish within %s after the primary call", e.timeout)
}

// Is matches any SecondaryDrainTimeoutErr, regardless of `timeout` value.
// Allows callers to use errors.Is on any SecondaryDrainTimeoutErr value.
func (SecondaryDrainTimeoutErr) Is(target error) bool {
	var e SecondaryDrainTimeoutErr
	ok := errors.As(target, &e)
	return ok
}

// isInternalCancel reports whether the cancel cause comes from the lifecycle logic of the tee.
// The Run funcs end without an error for these causes.
func isInternalCancel(cause error) bool {
	if cause == nil {
		return false
	}
	return errors.Is(cause, SecondaryReqBufferFullErr{}) ||
		errors.Is(cause, InboundCallRecvErr{}) ||
		errors.Is(cause, InboundCallCanceledErr{}) ||
		errors.Is(cause, SecondaryDrainTimeoutErr{})
}
