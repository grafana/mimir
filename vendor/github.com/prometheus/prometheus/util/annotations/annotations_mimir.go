// Copyright Grafana Labs
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package annotations

// This file has the parts of this package that are only in mimir-prometheus. They are
// in their own file, so that syncs from upstream conflict with them as little as possible.

import (
	"errors"

	"github.com/prometheus/prometheus/promql/parser/posrange"
)

// Error is an annotation that can be serialized and rebuilt, for example in another
// process. All kinds of annotations in this package implement it, and code outside this
// package can define its own kinds that merge and render like the ones in this package.
//
// Merge must return a new annotation instead of changing the receiver or the given
// error: the same annotation can be in more than one set of annotations, for example
// when an expression that is used several times in a query is only evaluated once, and
// each use must then be counted once.
//
// If Merge gets an annotation of another type, it must return one without details (see
// WithoutDetails). Annotations.Add only merges annotations with the same Error(), so the other
// annotation is the same one without its type, for example one rebuilt from a string by a
// process of an older version. Its details are not known, so adding them up is not possible.
type Error interface {
	annoError
	// GetPosition returns the position of the expression that caused the annotation.
	// A negative Start means that the position is unknown, for example because the
	// annotation was rebuilt from a serialized form that did not include it. Render
	// then shows no position.
	GetPosition() posrange.PositionRange
	// WithoutDetails returns a copy of the annotation that renders without any details
	// accumulated by merging, such as sample counts and time ranges, or the annotation itself
	// if it has no details. Merging with an annotation without details also gives one without
	// details. This is for annotations merged from parts that can overlap, for example cached
	// results that cover more than the query, where adding up the details would give wrong
	// numbers.
	WithoutDetails() error
}

var (
	_ Error = (*annoErr)(nil)
	_ Error = (*histogramQuantileForcedMonotonicityErr)(nil)
	_ Error = (*startTimeOverlapErr)(nil)
)

// WithoutDetails replaces each annotation in the map in-place with a copy without details
// (see Error.WithoutDetails), and returns the modified Annotations for convenience. Use it
// when the annotations were merged from parts that can overlap, so that details such as sample
// counts would be wrong.
func (a Annotations) WithoutDetails() Annotations {
	for key, err := range a {
		if anErr, ok := errors.AsType[Error](err); ok {
			a[key] = anErr.WithoutDetails()
		}
	}
	return a
}

// mergedPosition returns the position of an annotation merged from annotations at pos and other.
// It is pos, or other if pos is unknown (see Error.GetPosition). Annotations from a cache that
// doesn't store positions have an unknown position, and the merged annotation should still show
// the position of the others.
func mergedPosition(pos, other posrange.PositionRange) posrange.PositionRange {
	if pos.Start < 0 {
		return other
	}
	return pos
}

func (e *annoErr) GetPosition() posrange.PositionRange {
	return e.PositionRange
}

func (e *annoErr) WithoutDetails() error {
	return e
}

func (e *histogramQuantileForcedMonotonicityErr) GetPosition() posrange.PositionRange {
	return e.PositionRange
}

func (e *histogramQuantileForcedMonotonicityErr) WithoutDetails() error {
	return &histogramQuantileForcedMonotonicityErr{
		PositionRange:   e.PositionRange,
		Err:             e.Err,
		detailsStripped: true,
	}
}

// HistogramQuantileForcedMonotonicityKind identifies histogram_quantile forced monotonicity
// annotations in their serialized form. It must not change, because processes of different
// versions use it to agree on what a serialized annotation is.
const HistogramQuantileForcedMonotonicityKind = "histogram_quantile_forced_monotonicity"

// AnnotationKind returns HistogramQuantileForcedMonotonicityKind, so that code that serializes
// annotations can find how to serialize this one without trying each kind it knows.
func (e *histogramQuantileForcedMonotonicityErr) AnnotationKind() string {
	return HistogramQuantileForcedMonotonicityKind
}

func (e *histogramQuantileForcedMonotonicityErr) clone() *histogramQuantileForcedMonotonicityErr {
	c := *e
	return &c
}

func (e *startTimeOverlapErr) GetPosition() posrange.PositionRange {
	return e.PositionRange
}

func (e *startTimeOverlapErr) WithoutDetails() error {
	return &startTimeOverlapErr{
		PositionRange:   e.PositionRange,
		Err:             e.Err,
		metricName:      e.metricName,
		detailsStripped: true,
	}
}

func (e *startTimeOverlapErr) clone() *startTimeOverlapErr {
	c := *e
	return &c
}

// HistogramQuantileForcedMonotonicityDetails holds what a histogram_quantile forced
// monotonicity annotation has accumulated by merging. It is exported so that the
// annotation can be serialized and rebuilt without losing these details.
type HistogramQuantileForcedMonotonicityDetails struct {
	MinTs, MaxTs                  int64
	MinBucket, MaxBucket, MaxDiff float64
	// Count is the number of times the annotation was merged with another one.
	Count int
	// DetailsStripped is true if the annotation renders without details, see
	// WithoutDetails. The other fields are then not used.
	DetailsStripped bool
}

// GetHistogramQuantileForcedMonotonicityDetails returns the details of err, or false
// if err is not a histogram_quantile forced monotonicity annotation.
func GetHistogramQuantileForcedMonotonicityDetails(err error) (HistogramQuantileForcedMonotonicityDetails, bool) {
	var e *histogramQuantileForcedMonotonicityErr
	if !errors.As(err, &e) {
		return HistogramQuantileForcedMonotonicityDetails{}, false
	}
	return HistogramQuantileForcedMonotonicityDetails{
		MinTs:           e.minTs,
		MaxTs:           e.maxTs,
		MinBucket:       e.minBucket,
		MaxBucket:       e.maxBucket,
		MaxDiff:         e.maxDiff,
		Count:           e.count,
		DetailsStripped: e.detailsStripped,
	}, true
}

// NewHistogramQuantileForcedMonotonicityInfoWithDetails rebuilds a histogram_quantile
// forced monotonicity annotation. err must have the same message as the original
// annotation's Error(), and must wrap HistogramQuantileForcedMonotonicityInfo.
func NewHistogramQuantileForcedMonotonicityInfoWithDetails(err error, pos posrange.PositionRange, details HistogramQuantileForcedMonotonicityDetails) error {
	return &histogramQuantileForcedMonotonicityErr{
		PositionRange:   pos,
		Err:             err,
		minTs:           details.MinTs,
		maxTs:           details.MaxTs,
		minBucket:       details.MinBucket,
		maxBucket:       details.MaxBucket,
		maxDiff:         details.MaxDiff,
		count:           details.Count,
		detailsStripped: details.DetailsStripped,
	}
}
