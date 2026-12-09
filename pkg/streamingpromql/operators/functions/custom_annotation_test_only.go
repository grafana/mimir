// SPDX-License-Identifier: AGPL-3.0-only

// TEST ONLY, DO NOT PUSH: a custom annotation defined only in Mimir, to check that Mimir can add
// mergeable annotation kinds without changes to mimir-prometheus. sgn() emits it.

package functions

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/util/annotations"

	"github.com/grafana/mimir/pkg/querier/querierpb"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
)

var errSgnTestInfo = fmt.Errorf("%w: test-only custom Mimir annotation from sgn()", annotations.PromQLInfo)

type sgnTestAnnotation struct {
	pos             posrange.PositionRange
	series, samples uint64
	detailsStripped bool
}

var _ querierpb.NamedAnnotation = (*sgnTestAnnotation)(nil)

const testOnlySgnKind = "test_only_sgn"

func (a *sgnTestAnnotation) AnnotationKind() string { return testOnlySgnKind }

func (a *sgnTestAnnotation) Error() string { return errSgnTestInfo.Error() }
func (a *sgnTestAnnotation) Unwrap() error { return errSgnTestInfo }

func (a *sgnTestAnnotation) Render(query string) string {
	s := a.Error()
	if query == "" {
		return s
	}
	if !a.detailsStripped {
		s = fmt.Sprintf("%s, %d series and %d samples", s, a.series, a.samples)
	}
	if a.pos.Start >= 0 {
		s = fmt.Sprintf("%s (%s)", s, a.pos.StartPosInput(query, 0))
	}
	return s
}

func (a *sgnTestAnnotation) Merge(other error) error {
	o, ok := errors.AsType[*sgnTestAnnotation](other)
	if !ok {
		return a.WithoutDetails() // See annotations.Error.
	}
	merged := *a
	if merged.pos.Start < 0 {
		merged.pos = o.pos
	}
	merged.series += o.series
	merged.samples += o.samples
	merged.detailsStripped = a.detailsStripped || o.detailsStripped
	return &merged
}

func (a *sgnTestAnnotation) GetPosition() posrange.PositionRange { return a.pos }

func (a *sgnTestAnnotation) WithoutDetails() error {
	c := *a
	c.detailsStripped = true
	return &c
}

type sgnTestAnnotationKind struct{}

func (sgnTestAnnotationKind) Encode(err error) ([]byte, bool) {
	a, ok := errors.AsType[*sgnTestAnnotation](err)
	if !ok {
		return nil, false
	}
	b := binary.AppendUvarint(nil, a.series)
	b = binary.AppendUvarint(b, a.samples)
	if a.detailsStripped {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	return b, true
}

func (sgnTestAnnotationKind) Decode(_ string, pos posrange.PositionRange, state []byte) (annotations.Error, error) {
	series, n := binary.Uvarint(state)
	if n <= 0 {
		return nil, errors.New("invalid series")
	}
	state = state[n:]
	samples, n := binary.Uvarint(state)
	if n <= 0 || len(state) != n+1 {
		return nil, errors.New("invalid samples")
	}
	return &sgnTestAnnotation{pos: pos, series: series, samples: samples, detailsStripped: state[n] == 1}, nil
}

func init() {
	querierpb.RegisterAnnotationKind(testOnlySgnKind, sgnTestAnnotationKind{})
}

// sgnTestOperatorFactory is the sgn() factory, with an operator that emits sgnTestAnnotation.
func sgnTestOperatorFactory() FunctionOperatorFactory {
	inner := InstantVectorTransformationFunctionOperatorFactory("sgn", Sgn)
	return func(args []types.Operator, lbls labels.Labels, opParams *planning.OperatorParameters, pos posrange.PositionRange, timeRange types.QueryTimeRange) (types.Operator, error) {
		op, err := inner(args, lbls, opParams, pos, timeRange)
		if err != nil {
			return nil, err
		}
		return &sgnTestOperator{FunctionOverInstantVector: op.(*FunctionOverInstantVector), pos: pos}, nil
	}
}

type sgnTestOperator struct {
	*FunctionOverInstantVector
	pos             posrange.PositionRange
	series, samples uint64
}

func (o *sgnTestOperator) NextSeries(ctx context.Context) (types.InstantVectorSeriesData, error) {
	d, err := o.FunctionOverInstantVector.NextSeries(ctx)
	if err == nil {
		o.series++
		o.samples += uint64(len(d.Floats))
	}
	return d, err
}

func (o *sgnTestOperator) Finalize(ctx context.Context) (*types.OperatorEvaluationStats, annotations.Annotations, error) {
	stats, annos, err := o.FunctionOverInstantVector.Finalize(ctx)
	if err != nil {
		return stats, annos, err
	}
	if o.series > 0 {
		annos.Add(&sgnTestAnnotation{pos: o.pos, series: o.series, samples: o.samples})
	}
	return stats, annos, nil
}
