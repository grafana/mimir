// SPDX-License-Identifier: AGPL-3.0-only

package grpctee

import (
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"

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

type echoFrameServer struct {
	recorder callRecorder
}

func (s *echoFrameServer) RecordedCalls() []recordedCall {
	return s.recorder.all()
}

func (s *echoFrameServer) Echo(_ any, stream grpc.ServerStream) error {
	fullMethod, ok := grpc.MethodFromServerStream(stream)
	if !ok {
		return status.Errorf(codes.Internal, "ServerTransportStream not found in context")
	}

	md, _ := metadata.FromIncomingContext(stream.Context()) //lint:ignore faillint An echo server returns all keys.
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
