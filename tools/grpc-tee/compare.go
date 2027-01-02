// SPDX-License-Identifier: AGPL-3.0-only

package grpctee

import (
	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/gogo/protobuf/proto"
	"google.golang.org/grpc/metadata"
)

type BackendComparator interface {
	CmpHeader(preferred, secondary metadata.MD) error
	CmpEachMsg(preferred, secondary proto.Message) error
	CmpTrailer(preferred, secondary metadata.MD) error
	CmpErr(preferred, secondary error) error
}

// comparePair is a minimal placeholder for the real comparison.
// It logs when the two frames of a pair differ in length, or when one side has no frame.
func comparePair(logger log.Logger, fullMethod string, pair ResponseFramePair) {
	switch {
	case !pair.hasPreferred:
		level.Warn(logger).Log("msg", "secondary frame has no primary frame", "method", fullMethod, "secondary_bytes", len(pair.secondary))
	case !pair.hasSecondary:
		level.Warn(logger).Log("msg", "primary frame has no secondary frame", "method", fullMethod, "primary_bytes", len(pair.preferred))
	case len(pair.preferred) != len(pair.secondary):
		level.Warn(logger).Log("msg", "frame length mismatch", "method", fullMethod, "primary_bytes", len(pair.preferred), "secondary_bytes", len(pair.secondary))
	}
}

type CallComparison struct {
	Result       ComparisonResult
	PreferredErr error
	SecondaryErr error
}

type CallComparator struct {
	backendType *BackendType
	collector   *ResponseCollector
	// metrics?
	logger log.Logger
}

func NewCallComparator(
	backendType *BackendType,
	collector *ResponseCollector,
	logger log.Logger,
) *CallComparator {
	return &CallComparator{
		backendType: backendType,
		collector:   collector,
		logger:      logger,
	}
}

func (cc *CallComparator) Compare() *CallComparison {
	_, _ = cc.collector.AwaitHeaders()
	framesOk := true
	for framesOk {
		_, framesOk = cc.collector.AwaitResponseFramePair()
	}
	_, _ = cc.collector.AwaitTrailers()
	preferredErr, secondaryErr := cc.collector.AwaitErrors()
	return &CallComparison{
		"",
		preferredErr,
		secondaryErr,
	}
}
