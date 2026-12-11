// SPDX-License-Identifier: AGPL-3.0-only

package querierpb

import (
	"fmt"

	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/util/annotations"
)

// AnnotationKind encodes and decodes one kind of mergeable annotation, so that annotations
// of that kind can still be merged with each other after they are sent between queriers and
// query-frontends or stored in a cache. For example, merging adds up how many samples a
// histogram_quantile forced monotonicity annotation applies to across all shards of a query.
//
// Annotations that don't name a registered kind (see NamedAnnotation) are sent with only their
// message and position, so they are not merged after they are decoded.
//
// To add a new kind of mergeable annotation, implement NamedAnnotation for it, and register an
// AnnotationKind for it with RegisterAnnotationKind, with the name that its AnnotationKind method
// returns. If merging adds up details, such as sample counts, its WithoutDetails must remove them
// and Merge must keep them removed, and Encode and Decode must keep whether they were removed.
type AnnotationKind interface {
	// Encode returns the state needed to rebuild err with Decode, or false if err is not of
	// this kind.
	Encode(err error) (state []byte, ok bool)

	// Decode rebuilds an annotation of this kind from its raw message (the original's Error()),
	// its position and the state that Encode returned. A negative pos.Start means that the
	// position is unknown.
	Decode(message string, pos posrange.PositionRange, state []byte) (annotations.Error, error)
}

// NamedAnnotation is an annotation that names its AnnotationKind, so that encoding finds the kind
// with one lookup, and the name is defined in one place, next to the annotation.
type NamedAnnotation interface {
	annotations.Error

	// AnnotationKind returns the name that the annotation's AnnotationKind is registered with.
	// The name must not change once released: queriers and query-frontends of different
	// versions use it to agree on which kind an encoded annotation is.
	AnnotationKind() string
}

// annotationKinds holds the registered kinds by name.
var annotationKinds = map[string]AnnotationKind{}

// RegisterAnnotationKind registers an AnnotationKind with a name. Call it from an init function,
// so that the kind is registered before any annotations are encoded or decoded. It panics if the
// name is empty or already registered.
func RegisterAnnotationKind(name string, kind AnnotationKind) {
	if name == "" {
		panic("RegisterAnnotationKind called with an empty name")
	}
	if _, exists := annotationKinds[name]; exists {
		panic(fmt.Sprintf("RegisterAnnotationKind already registered kind %q", name))
	}

	annotationKinds[name] = kind
}

func init() {
	RegisterAnnotationKind(annotations.HistogramQuantileForcedMonotonicityKind, histogramQuantileForcedMonotonicityKind{})
}

// histogramQuantileForcedMonotonicityKind keeps the time range, bucket range, maximum difference
// and sample count of a histogram_quantile forced monotonicity annotation, so that they add up
// across shards, split time ranges and cache entries.
type histogramQuantileForcedMonotonicityKind struct{}

func (histogramQuantileForcedMonotonicityKind) Encode(err error) ([]byte, bool) {
	details, ok := annotations.GetHistogramQuantileForcedMonotonicityDetails(err)
	if !ok {
		return nil, false
	}

	state := HistogramQuantileForcedMonotonicityState{
		MinTs:           details.MinTs,
		MaxTs:           details.MaxTs,
		MinBucket:       details.MinBucket,
		MaxBucket:       details.MaxBucket,
		MaxDiff:         details.MaxDiff,
		Count:           int64(details.Count),
		DetailsStripped: details.DetailsStripped,
	}

	b, marshalErr := state.Marshal()
	if marshalErr != nil {
		return nil, false
	}

	return b, true
}

func (histogramQuantileForcedMonotonicityKind) Decode(message string, pos posrange.PositionRange, state []byte) (annotations.Error, error) {
	var s HistogramQuantileForcedMonotonicityState
	if err := s.Unmarshal(state); err != nil {
		return nil, err
	}

	// The message includes the metric name, if any, so a rebuilt annotation merges only with
	// annotations for the same metric, like the original.
	inner := &messageError{message: message, wrapped: annotations.HistogramQuantileForcedMonotonicityInfo}
	anno := annotations.NewHistogramQuantileForcedMonotonicityInfoWithDetails(inner, pos, annotations.HistogramQuantileForcedMonotonicityDetails{
		MinTs:           s.MinTs,
		MaxTs:           s.MaxTs,
		MinBucket:       s.MinBucket,
		MaxBucket:       s.MaxBucket,
		MaxDiff:         s.MaxDiff,
		Count:           int(s.Count),
		DetailsStripped: s.DetailsStripped,
	})

	anErr, ok := anno.(annotations.Error)
	if !ok {
		return nil, fmt.Errorf("rebuilt histogram_quantile forced monotonicity annotation has unexpected type %T", anno)
	}

	return anErr, nil
}

// messageError has a given message and wraps another error, so that a rebuilt annotation has the
// same message as the original, and errors.Is still identifies what it is.
type messageError struct {
	message string
	wrapped error
}

func (e *messageError) Error() string { return e.message }
func (e *messageError) Unwrap() error { return e.wrapped }
