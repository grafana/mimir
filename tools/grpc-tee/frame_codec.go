// SPDX-License-Identifier: AGPL-3.0-only

package grpctee

import (
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
)

// Frame holds the opaque raw bytes of one gRPC message.
// FrameCodec copies received gRPC message bytes into a Frame without decoding.
type Frame []byte

// FrameCodec handles messages as raw bytes.
type FrameCodec struct{}

var _ encoding.CodecV2 = FrameCodec{}

func (FrameCodec) Name() string { return "proto" }

func (FrameCodec) Marshal(v any) (mem.BufferSlice, error) {
	if f, ok := v.(*Frame); ok {
		// SliceBuffer does not take the frame from a pool, so the Free call of gRPC after the send has no effect.
		return mem.BufferSlice{mem.SliceBuffer(*f)}, nil
	}
	return encoding.GetCodecV2("proto").Marshal(v)
}

// Unmarshal implements the V2 gRPC codec, so `data` refers to pooled gRPC buffers.
// gRPC returns the `data` buffer to the pool after Unmarshal returns.
// BufferSlice.Materialize copies the bytes into a new slice so a Frame never refers to a pooled buffer.
// The Tee collects request and response frames for later comparison,
// so the slice must remain valid beyond the request/response lifecycle.
//
// Note: use len() of the `v` Unmarshal target to test for empty frame if needed.
// BufferSlice.Materialize returns nil byte slices for empty gRPC messages.
// The gRPC wire format does not distinguish an empty message from a nil message.
// Both nil and empty gRPC messages are encoded upon send as a zero-length message.
// For a protobuf codec, empty messages decode as all default values for the protobuf type.
// The FrameCodec's opaque Frame type is a byte slice and Go's default slice is nil
// so this mirrors the "default value of the type" pattern.
func (FrameCodec) Unmarshal(data mem.BufferSlice, v any) error {
	if f, ok := v.(*Frame); ok {
		*f = data.Materialize()
		return nil
	}
	// Fallback: gRPC services which are not part of the Tee path such as the gRPC health checks
	// have their own generated handlers which pass non-Frame message types as v.
	return encoding.GetCodecV2("proto").Unmarshal(data, v)
}
