// SPDX-License-Identifier: AGPL-3.0-only

package grpctee

import (
	"context"
	"sync"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Tee configures and runs all tee operations.
//
// The `Handle` method implements the gRPC server `StreamHandler` interface
// to proxy requests/responses between the inbound caller and primary and secondary backends.
//
// The inbound gRPC call lifecycle ends when `Handle` returns.
// Tasks which may outlive the inbound caller <-> primary backend lifecycle must not be block Handle;
// these tasks are added to the Tee's waitgroup to be awaited during shutdown and avoid goroutine leaks in tests.
type Tee struct {
	cfg              TeeConfig
	backendType      *BackendType
	primaryBackend   Backend
	secondaryBackend Backend

	onCompare func(*CallComparison)

	wg sync.WaitGroup
	// stopCtx ends when Stop is called. It cancels the secondary calls that still run.
	stopCtx context.Context
	stop    context.CancelFunc

	logger log.Logger
}

func NewTee(
	backendType *BackendType,
	onCompare func(*CallComparison),
	cfg TeeConfig,
	logger log.Logger,
) *Tee {
	stopCtx, stop := context.WithCancel(context.Background())
	return &Tee{
		cfg:         cfg,
		backendType: backendType,
		onCompare:   onCompare,
		logger:      logger,
		stopCtx:     stopCtx,
		stop:        stop,
	}
}

// SetBackends sets the backends. Call it before the gRPC server starts.
func (t *Tee) SetBackends(primary, secondary Backend) {
	t.primaryBackend = primary
	t.secondaryBackend = secondary
}

// Stop cancels the secondary calls that still run, and waits for the goroutines of finished calls.
// Call it after the gRPC server has stopped, so no new call can start.
func (t *Tee) Stop() {
	t.stop()
	t.wg.Wait()
}

func (t *Tee) Handle(_ any, inboundStream grpc.ServerStream) error {
	fullMethod, ok := grpc.MethodFromServerStream(inboundStream)
	if !ok {
		return status.Errorf(codes.Internal, "method not found in server stream context")
	}
	if t.primaryBackend == nil || t.secondaryBackend == nil {
		return status.Errorf(codes.FailedPrecondition, "tee backends are not configured")
	}
	callLogger := log.With(t.logger, "method", fullMethod)

	resCollector := NewResponseCollector()
	callComparator := NewCallComparator(
		t.backendType, resCollector, callLogger,
	)

	primaryStream, _, err := openPrimaryBackendStream(
		inboundStream, fullMethod, nil, t.primaryBackend,
	)
	if err != nil {
		// The error from NewStream is a gRPC status error, so the client gets the same code.
		return err
	}

	secondaryCall := NewSecondaryCall(
		inboundStream, fullMethod, t.secondaryBackend, nil, resCollector, t.cfg, callLogger,
	)

	return t.ProxyAll(
		inboundStream, primaryStream, secondaryCall,
		resCollector, callComparator, callLogger,
	)
}

// ProxyAll runs and manages lifecycles for all Tee operations.
func (t *Tee) ProxyAll(
	inboundStream grpc.ServerStream,
	primaryStream grpc.ClientStream,
	secondaryCall SecondaryCall,
	resCollector *ResponseCollector,
	callComparator *CallComparator,
	callLogger log.Logger,
) error {

	// Start response collector and add to Tee's waitgroup;
	// it can outlive the inbound gRPC call lifecycle.
	t.wg.Go(func() { resCollector.RunCollect() })
	t.wg.Go(func() {
		comparison := callComparator.Compare()
		if t.onCompare != nil {
			t.onCompare(comparison)
		}
	})

	// Start the secondary call lifecycle to forward request frames and collect response frames.
	secondaryDone := make(chan struct{})
	t.wg.Go(func() {
		// Run returns detailed errors, including the cause of a cancel.
		resCollector.CloseSecondary(secondaryCall.Run())
		close(secondaryDone)
	})

	// Start the request forwarding to primary and secondary backends.
	// This is not awaited - response forwarding is awaited later.
	// Request forwarding returns errors only for inbound call -> primary backend proxy.
	// Proxy to secondary backend is async - secondary backend errors are reported to collector.
	t.wg.Go(func() {
		err := t.forwardRequests(inboundStream, primaryStream, secondaryCall)
		if err != nil {
			level.Error(callLogger).Log(
				"msg", "failed to forward requests from inbound caller to primary backend",
				"err", err,
			)
			secondaryCall.Cancel(err)
		}
	})

	// Start a watcher goroutine to handle the extended timeout for a secondary call
	// which lasts after the proxying between inbound and primary backend is complete.
	startSecondaryDrainTimeout := make(chan struct{}) // Block drain timeout goroutine until primary is done.
	t.wg.Go(func() {
		<-startSecondaryDrainTimeout
		timer := time.NewTimer(t.cfg.SecondaryDrainTimeout)
		defer timer.Stop()

		select {
		case <-secondaryDone:
		case <-timer.C:
			level.Warn(callLogger).Log(
				"msg", "secondary backend failed to complete within drain timeout; canceling",
				"timeout", t.cfg.SecondaryDrainTimeout,
			)
			secondaryCall.Cancel(SecondaryDrainTimeoutErr{timeout: t.cfg.SecondaryDrainTimeout})
		}
	})

	// Forward responses from primary backend to inbound client.
	// This is the only operation which is awaited before return.
	// This err contains the actual backend failure and is returned by Handle to the client
	err := forwardPrimaryResponses(inboundStream, primaryStream, resCollector)
	if err != nil {
		// This error covers any failure by the primary backend.
		level.Error(callLogger).Log(
			"msg", "failed to forward responses from primary backend to inbound caller",
			"err", err,
		)
		secondaryCall.Cancel(err)
	} else if inboundStream.Context().Err() != nil {
		// Rare case where backend completed successfully but inbound context has error:
		// Inbound canceled/failed after final response message was already buffered to grpc Send.
		err = context.Cause(inboundStream.Context())
		secondaryCall.Cancel(InboundCallCanceledErr{cause: err})
	}
	resCollector.ClosePreferred(err)

	// Primary call is done; kick off secondary drain regardless of success/failure.
	close(startSecondaryDrainTimeout)
	return err
}
