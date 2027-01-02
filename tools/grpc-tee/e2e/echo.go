// SPDX-License-Identifier: AGPL-3.0-only

package e2e

import (
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/grafana/mimir/tools/grpc-tee"
)

const (
	echoMethodKey     = "X-Echo-Method"
	echoFrameCountKey = "X-Echo-Frame-Count"
)

// echoBackend implements grpctee.Backend for echoFrameServer.
type echoBackend struct {
	name   string
	server *echoFrameServer
	conn   *grpc.ClientConn
}

func (b *echoBackend) Name() string           { return b.name }
func (b *echoBackend) Conn() *grpc.ClientConn { return b.conn }

// echoFrameServer implements a basic gRPC server to demonstrate the gRPC tee.
// It records the calls it receives for logging in a demo app or assertion in tests
// and provides configuration options to enable testing
// of the call lifecycle and success / error propagation of the gRPC tee.
type echoFrameServer struct {
	grpcServer *grpc.Server
	recorder   callRecorder
	wg         sync.WaitGroup

	delayMs          int64
	crashAfterFrames int
}

func (s *echoFrameServer) RecordedCalls() []recordedCall {
	return s.recorder.all()
}

func (s *echoFrameServer) Wait() {
	s.wg.Wait()
}

// Crash stops the gRPC server immediately.
// It cancels active streams and closes the listener.
func (s *echoFrameServer) Crash() { s.grpcServer.Stop() }

// Echo implements grpc.StreamHandler to pass to a grpc.UnknownServiceHandler.
func (s *echoFrameServer) Echo(_ any, stream grpc.ServerStream) error {
	if s.delayMs > 0 {
		time.Sleep(time.Duration(s.delayMs) * time.Millisecond)
	}

	fullMethod, ok := grpc.MethodFromServerStream(stream)
	if !ok {
		return status.Errorf(codes.Internal, "ServerTransportStream not found in context")
	}

	md, _ := metadata.FromIncomingContext(stream.Context())
	header := copyValidMetadata(md)
	header.Set(echoMethodKey, fullMethod)
	if err := stream.SendHeader(header); err != nil {
		return err
	}

	call := recordedCall{Method: fullMethod, Metadata: copyValidMetadata(md)}
	defer func() { s.recorder.add(call) }()

	frameCount := 0
	defer func() {
		stream.SetTrailer(metadata.Pairs(echoFrameCountKey, strconv.Itoa(frameCount)))
	}()

	for {
		var frame grpctee.Frame
		if err := stream.RecvMsg(&frame); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}

		call.Frames = append(call.Frames, slices.Clone(frame))
		if err := stream.SendMsg(&frame); err != nil {
			return err
		}
		frameCount++

		if s.crashAfterFrames > 0 && frameCount == s.crashAfterFrames {
			s.wg.Go(func() { s.Crash() }) // Stop in a goroutine so handler can return.
			return status.Error(codes.Unavailable, "simulated crash")
		}
	}
}

func copyValidMetadata(md metadata.MD) metadata.MD {
	out := metadata.MD{}
	for key, values := range md {
		if strings.HasPrefix(key, ":") { // skip HTTP/2 pseudo-headers
			continue
		}
		if strings.HasPrefix(key, "grpc-") { // skip gRPC reserved headers
			continue
		}
		out[key] = slices.Clone(values)
	}
	return out
}

type recordedCall struct {
	Method   string
	Metadata metadata.MD
	Frames   []grpctee.Frame
}

type callRecorder struct {
	mu    sync.Mutex
	calls []recordedCall
}

func (r *callRecorder) add(call recordedCall) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, call)
}

func (r *callRecorder) all() []recordedCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}
