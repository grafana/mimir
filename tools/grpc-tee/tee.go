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

type Tee struct {
	cfg              TeeConfig
	backendType      *BackendType
	primaryBackend   Backend
	secondaryBackend Backend
	l                log.Logger
	// compare receives every pair of response frames. Tests replace it.
	compare func(logger log.Logger, fullMethod string, pair ResponseFramePair)

	// stopCtx ends when Stop is called. It cancels the secondary calls that still run.
	stopCtx context.Context
	stop    context.CancelFunc
	// wg tracks the goroutines that finish a call after Handle has returned.
	wg sync.WaitGroup
}

func NewTee(cfg TeeConfig, backendType *BackendType, logger log.Logger) *Tee {
	stopCtx, stop := context.WithCancel(context.Background())
	return &Tee{
		cfg:         cfg,
		backendType: backendType,
		l:           logger,
		compare:     comparePair,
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

func (t *Tee) Handle(_ any, serverStream grpc.ServerStream) error {
	fullMethod, ok := grpc.MethodFromServerStream(serverStream)
	if !ok {
		return status.Errorf(codes.Internal, "ServerTransportStream not found in context")
	}
	if t.primaryBackend == nil || t.secondaryBackend == nil {
		return status.Errorf(codes.FailedPrecondition, "tee backends are not configured")
	}
	l := log.With(t.l, "method", fullMethod)

	// Start response collector and add to Tee's waitgroup;
	// it can outlive the inbound gRPC call lifecycle.
	resCollector := NewResponseCollector()
	//t.wg.Go(func() { resCollector.RunCollect() })

	primaryStream, _, err := openPrimaryBackendStream(
		serverStream, fullMethod, nil, t.primaryBackend,
	)
	if err != nil {
		// The error from NewStream is a gRPC status error, so the client gets the same code.
		return err
	}

	secondaryCall := NewSecondaryCall(
		serverStream, fullMethod, t.secondaryBackend, nil, resCollector, t.cfg, l,
	)

	//return t.Tee(l, fullMethod, serverStream, primaryStream, secondaryStream, secondaryStreamCancel)
	return t.ProxyAll(
		serverStream, primaryStream, secondaryCall, resCollector, l,
	)
}

// ProxyAll runs and manages lifecycles for all Tee operations
// The inbound gRPC call lifecycle ends when `Handle` returns.
// Tasks which may last longer than the inbound call must not be awaited before ProxyAll returns.
// These tasks should be added to the Tee's waitgroup
// so they can be awaited during shutdown and avoid goroutine leaks in tests.
func (t *Tee) ProxyAll(
	inboundStream grpc.ServerStream,
	primaryStream grpc.ClientStream,
	secondaryCall SecondaryCall,
	resCollector *ResponseCollector,
	callLogger log.Logger,
) error {

	// Start response collector.
	t.wg.Go(func() { resCollector.RunCollect() })

	// Start the secondary call lifecycle to forward request frames and collect response frames.
	secondaryDone := make(chan struct{})
	t.wg.Go(func() {
		// Run returns detailed errors, including the cause of a cancel.
		resCollector.CloseSecondary(secondaryCall.Run())
		close(secondaryDone)
	})

	// Start the request forwarding with channel to report completion with the error if any.
	// Channel reports errors only for proxying requests between inbound call and primary backend.
	//proxyRequestsPrimaryDone := make(chan error, 1)
	t.wg.Go(func() {
		err := t.forwardRequests(inboundStream, primaryStream, secondaryCall)
		if err != nil {
			level.Error(callLogger).Log(
				"msg", "the request forwarding to primary backend ended with an error",
				"err", err,
			)
		}
		// TODO - is this the only place where we don't cancel secondary on error?
		//proxyRequestsPrimaryDone <- err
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
			level.Warn(t.l).Log("msg", "the secondary stream did not end in time, canceling it", "timeout", t.cfg.SecondaryDrainTimeout)
			secondaryCall.Cancel(SecondaryDrainTimeoutErr{timeout: t.cfg.SecondaryDrainTimeout})
		}
	})

	// Forward responses from primary backend to inbound client.
	// This is the only operation which is awaited before return.
	err := forwardPrimaryResponses(inboundStream, primaryStream, resCollector, callLogger)
	if err != nil {
		// This error has the most detail from receiving from primary or forwarding to inbound client.
		secondaryCall.Cancel(err)
	} else if inboundStream.Context().Err() != nil {
		// Inbound context failed after final response message was successfully buffered to send.
		err = context.Cause(inboundStream.Context())
		secondaryCall.Cancel(InboundCallCanceledErr{cause: err})
	}
	resCollector.ClosePrimary(err)

	// Primary call is done; kick off secondary drain regardless of success/failure.
	close(startSecondaryDrainTimeout)
	return err
}
