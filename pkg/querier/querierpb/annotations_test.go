// SPDX-License-Identifier: AGPL-3.0-only

package querierpb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/go-kit/log"
	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/util/annotations"
	"github.com/stretchr/testify/require"
)

func TestAnnotations_Decode(t *testing.T) {
	encoded := Annotations{
		Warnings: []string{
			"warning: something isn't quite right",
			"warning: something else isn't quite right",
		},
		Infos: []string{
			"info: you should know about this",
			"info: you should know about this too",
		},
	}

	decoded := encoded.Decode(log.NewNopLogger())

	// If these tests fail, then the errors we're adding to the set of annotations likely
	// don't wrap PromQLInfo / PromQLWarning correctly.
	warnings, infos := decoded.AsStrings("", 0, 0)
	require.ElementsMatch(t, []string{"warning: something isn't quite right", "warning: something else isn't quite right"}, warnings)
	require.ElementsMatch(t, []string{"info: you should know about this", "info: you should know about this too"}, infos)
}

func TestAnnotations_Decode_UsesTypedAnnotationsWhenSet(t *testing.T) {
	encoded := Annotations{
		Warnings: []string{"PromQL warning: from the strings"},
		Typed:    []Annotation{{Message: "PromQL warning: from the typed annotations"}},
	}

	warnings, infos := encoded.Decode(log.NewNopLogger()).AsStrings("", 0, 0)
	require.Equal(t, []string{"PromQL warning: from the typed annotations"}, warnings)
	require.Empty(t, infos)
}

const testQuery = `histogram_quantile(0.5, rate(foo_bucket[5m])) + quantile(2, bar)`

var (
	histogramPosition = posrange.PositionRange{Start: 24, End: 44}
	quantilePosition  = posrange.PositionRange{Start: 57, End: 58}
)

func TestEncodeAnnotations_RoundTrip(t *testing.T) {
	testCases := map[string]struct {
		annotations func() annotations.Annotations
		expectKinds []string
	}{
		"warning with a position": {
			annotations: func() annotations.Annotations {
				return annotationsOf(annotations.NewInvalidQuantileWarning(2, quantilePosition))
			},
			expectKinds: []string{""},
		},
		"info with a position": {
			annotations: func() annotations.Annotations {
				return annotationsOf(annotations.NewPossibleNonCounterInfo("foo", histogramPosition))
			},
			expectKinds: []string{""},
		},
		"histogram_quantile forced monotonicity info with merged details": {
			annotations: func() annotations.Annotations {
				return annotationsOf(
					annotations.NewHistogramQuantileForcedMonotonicityInfo("foo", histogramPosition, 60_000, 1, 10, 0.5),
					annotations.NewHistogramQuantileForcedMonotonicityInfo("foo", histogramPosition, 120_000, 0.1, 5, 2),
				)
			},
			expectKinds: []string{"histogram_quantile_forced_monotonicity"},
		},
		"histogram_quantile forced monotonicity info without details": {
			annotations: func() annotations.Annotations {
				return annotationsOf(
					annotations.NewHistogramQuantileForcedMonotonicityInfo("foo", histogramPosition, 60_000, 1, 10, 0.5),
					annotations.NewHistogramQuantileForcedMonotonicityInfo("foo", histogramPosition, 120_000, 0.1, 5, 2),
				).WithoutDetails()
			},
			expectKinds: []string{"histogram_quantile_forced_monotonicity"},
		},
		"annotation decoded from strings": {
			annotations: func() annotations.Annotations {
				return annotationsOf(NewWarningAnnotation("PromQL warning: something (1:5)"))
			},
			expectKinds: []string{""},
		},
		"warnings and infos of several kinds": {
			annotations: func() annotations.Annotations {
				return annotationsOf(
					annotations.NewInvalidQuantileWarning(2, quantilePosition),
					annotations.NewPossibleNonCounterInfo("foo", histogramPosition),
					annotations.NewHistogramQuantileForcedMonotonicityInfo("foo", histogramPosition, 60_000, 1, 10, 0.5),
				)
			},
			expectKinds: []string{"histogram_quantile_forced_monotonicity", "", ""},
		},
		"kind registered outside the annotations package": {
			annotations: func() annotations.Annotations {
				return annotationsOf(
					&testCountingAnnotation{count: 2, pos: quantilePosition},
					&testCountingAnnotation{count: 3, pos: quantilePosition},
				)
			},
			expectKinds: []string{testCountingKindName},
		},
		"annotation that names a kind that isn't registered": {
			annotations: func() annotations.Annotations {
				return annotationsOf(&testNamedAnnotation{kind: "kind-that-is-not-registered", pos: quantilePosition})
			},
			expectKinds: []string{""},
		},
		"annotation that names a kind that doesn't encode it": {
			annotations: func() annotations.Annotations {
				return annotationsOf(&testNamedAnnotation{kind: testCountingKindName, pos: quantilePosition})
			},
			expectKinds: []string{""},
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			encoded := EncodeAnnotations(testCase.annotations(), testQuery)

			kinds := make([]string, 0, len(encoded.Typed))
			for _, typed := range encoded.Typed {
				kinds = append(kinds, typed.Kind)
			}
			require.ElementsMatch(t, testCase.expectKinds, kinds)

			expectedStringWarnings, expectedStringInfos := testCase.annotations().WithoutDetails().AsStrings(testQuery, 0, 0)
			require.ElementsMatch(t, expectedStringWarnings, encoded.Warnings, "query-frontends from before typed annotations only read these strings")
			require.ElementsMatch(t, expectedStringInfos, encoded.Infos, "query-frontends from before typed annotations only read these strings")

			expectedWarnings, expectedInfos := testCase.annotations().AsStrings(testQuery, 0, 0)
			warnings, infos := encoded.Decode(log.NewNopLogger()).AsStrings(testQuery, 0, 0)
			require.ElementsMatch(t, expectedWarnings, warnings)
			require.ElementsMatch(t, expectedInfos, infos)
		})
	}
}

func TestEncodeAnnotations_DecodedAnnotationsMergeLikeTheOriginals(t *testing.T) {
	// Each function returns the annotations of one shard of a query. Fresh instances are
	// created on each call, because merging changes the annotations that are merged into.
	shards := []func() annotations.Annotations{
		func() annotations.Annotations {
			return annotationsOf(
				annotations.NewHistogramQuantileForcedMonotonicityInfo("foo", histogramPosition, 60_000, 1, 10, 0.5),
				annotations.NewHistogramQuantileForcedMonotonicityInfo("foo", histogramPosition, 120_000, 1, 10, 0.5),
				annotations.NewInvalidQuantileWarning(2, quantilePosition),
			)
		},
		func() annotations.Annotations {
			return annotationsOf(
				annotations.NewHistogramQuantileForcedMonotonicityInfo("foo", histogramPosition, 180_000, 0.1, 5, 2),
				annotations.NewHistogramQuantileForcedMonotonicityInfo("other", histogramPosition, 180_000, 1, 2, 1),
				annotations.NewInvalidQuantileWarning(2, quantilePosition),
			)
		},
	}

	var expected, actual annotations.Annotations
	for _, shard := range shards {
		expected.Merge(shard())

		encoded := EncodeAnnotations(shard(), testQuery)
		actual.Merge(encoded.Decode(log.NewNopLogger()))
	}

	expectedWarnings, expectedInfos := expected.AsStrings(testQuery, 0, 0)
	warnings, infos := actual.AsStrings(testQuery, 0, 0)
	require.ElementsMatch(t, expectedWarnings, warnings)
	require.ElementsMatch(t, expectedInfos, infos)

	require.ElementsMatch(t, []string{
		`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) for metric name "foo", from buckets 0.1 to 10, with a max diff of 2, over 3 samples from 1970-01-01T00:01:00Z to 1970-01-01T00:03:00Z (1:25)`,
		`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) for metric name "other", from buckets 1 to 2, with a max diff of 1, over 1 samples from 1970-01-01T00:03:00Z to 1970-01-01T00:03:00Z (1:25)`,
	}, infos)
	require.Equal(t, []string{`PromQL warning: quantile value should be between 0 and 1, got 2 (1:58)`}, warnings)
}

func TestAnnotations_WithoutDetails_StaysWithoutDetailsWhenMerged(t *testing.T) {
	const plainInfo = `PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) for metric name "foo"`

	withDetails := func() annotations.Annotations {
		return annotationsOf(
			annotations.NewHistogramQuantileForcedMonotonicityInfo("foo", histogramPosition, 60_000, 1, 10, 0.5),
			&testCountingAnnotation{count: 2, pos: quantilePosition},
		)
	}
	withoutDetails := func() annotations.Annotations {
		return annotationsOf(
			annotations.NewHistogramQuantileForcedMonotonicityInfo("foo", histogramPosition, 120_000, 0.1, 5, 2),
			&testCountingAnnotation{count: 3, pos: quantilePosition},
		).WithoutDetails()
	}
	encodedAndDecoded := func(f func() annotations.Annotations) func() annotations.Annotations {
		return func() annotations.Annotations {
			encoded := EncodeAnnotations(f(), testQuery)
			return encoded.Decode(log.NewNopLogger())
		}
	}
	// withoutKind gives the annotations as a process sends them if it doesn't know their kind, for
	// example a querier of an older version, before their kind was added. Their details are lost.
	withoutKind := func(f func() annotations.Annotations) func() annotations.Annotations {
		return func() annotations.Annotations {
			encoded := EncodeAnnotations(f(), testQuery)
			for i := range encoded.Typed {
				encoded.Typed[i].Kind = ""
				encoded.Typed[i].State = nil
			}
			return encoded.Decode(log.NewNopLogger())
		}
	}
	// onlyStrings gives the annotations as cache entries from before typed annotations have them,
	// if they were written without the query expression: only the messages, without a position.
	onlyStrings := func(f func() annotations.Annotations) func() annotations.Annotations {
		return func() annotations.Annotations {
			encoded := EncodeAnnotations(f(), "")
			encoded.Typed = nil
			return encoded.Decode(log.NewNopLogger())
		}
	}

	testCases := map[string]struct {
		parts []func() annotations.Annotations
		// noPosition is true if the merged annotation is the one that was decoded without a position.
		noPosition bool
	}{
		"without details merged into with details":                         {parts: []func() annotations.Annotations{withDetails, withoutDetails}},
		"with details merged into without details":                         {parts: []func() annotations.Annotations{withoutDetails, withDetails}},
		"without details merged into with details, after encoding":         {parts: []func() annotations.Annotations{encodedAndDecoded(withDetails), encodedAndDecoded(withoutDetails)}},
		"with details merged into without details, after encoding":         {parts: []func() annotations.Annotations{encodedAndDecoded(withoutDetails), encodedAndDecoded(withDetails)}},
		"without details merged into without details, after encoding both": {parts: []func() annotations.Annotations{encodedAndDecoded(withoutDetails), encodedAndDecoded(withoutDetails)}},
		"without kind merged into with details":                            {parts: []func() annotations.Annotations{encodedAndDecoded(withDetails), withoutKind(withDetails)}},
		"with details merged into without kind":                            {parts: []func() annotations.Annotations{withoutKind(withDetails), encodedAndDecoded(withDetails)}},
		"with details merged into without kind, then more details":         {parts: []func() annotations.Annotations{withoutKind(withDetails), encodedAndDecoded(withDetails), encodedAndDecoded(withDetails)}},
		"with details merged into only strings":                            {parts: []func() annotations.Annotations{onlyStrings(withDetails), encodedAndDecoded(withDetails)}},
		"only strings merged into with details":                            {parts: []func() annotations.Annotations{encodedAndDecoded(withDetails), onlyStrings(withDetails)}, noPosition: true},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			var merged annotations.Annotations
			for _, part := range testCase.parts {
				merged.Merge(part())
			}

			expectedInfo, expectedWarning := plainInfo+" (1:25)", "PromQL warning: counted (1:58)"
			if testCase.noPosition {
				expectedInfo, expectedWarning = plainInfo, "PromQL warning: counted"
			}

			warnings, infos := merged.AsStrings(testQuery, 0, 0)
			require.Equal(t, []string{expectedInfo}, infos)
			require.Equal(t, []string{expectedWarning}, warnings)
		})
	}
}

func TestEncodeAnnotations_StringsAreTheSameForAnnotationsWithDifferentDetails(t *testing.T) {
	// A query-frontend from before typed annotations only reads the strings, and only removes
	// annotations that are the same string. So the same annotation from different shards must
	// give the same string.
	var merged annotations.Annotations
	for _, ts := range []int64{60_000, 120_000} {
		shard := annotationsOf(annotations.NewHistogramQuantileForcedMonotonicityInfo("foo", histogramPosition, ts, 1, 10, 0.5))

		encoded := EncodeAnnotations(shard, testQuery)
		encoded.Typed = nil
		merged.Merge(encoded.Decode(log.NewNopLogger()))

		// The annotations that were encoded keep their details.
		_, infos := shard.AsStrings(testQuery, 0, 0)
		require.Len(t, infos, 1)
		require.Contains(t, infos[0], "over 1 samples")
	}

	warnings, infos := merged.AsStrings(testQuery, 0, 0)
	require.Empty(t, warnings)
	require.Equal(t, []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) for metric name "foo" (1:25)`}, infos)
}

func TestEncodeAnnotations_WithoutExpression(t *testing.T) {
	annos := annotationsOf(
		annotations.NewInvalidQuantileWarning(2, quantilePosition),
		annotations.NewHistogramQuantileForcedMonotonicityInfo("foo", histogramPosition, 60_000, 1, 10, 0.5),
	)

	encoded := EncodeAnnotations(annos, "")
	for _, typed := range encoded.Typed {
		require.Nil(t, typed.Position, "positions can't be used without the expression they refer to")
	}

	// Rendering with a query must not add a position, as it could point to the wrong place.
	warnings, infos := encoded.Decode(log.NewNopLogger()).AsStrings(testQuery, 0, 0)
	require.Equal(t, []string{`PromQL warning: quantile value should be between 0 and 1, got 2`}, warnings)
	require.Equal(t, []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) for metric name "foo", from buckets 1 to 10, with a max diff of 0.5, over 1 samples from 1970-01-01T00:01:00Z to 1970-01-01T00:01:00Z`}, infos)
}

func TestAnnotation_Decode_FallsBackToUnmergedAnnotation(t *testing.T) {
	testCases := map[string]struct {
		typed       Annotation
		expectedLog string
	}{
		"no kind": {
			typed: Annotation{
				Message:  "PromQL info: something happened",
				Info:     true,
				Position: &AnnotationPosition{Start: 24, End: 44},
			},
		},
		"unknown kind": {
			typed: Annotation{
				Kind:     "kind-from-a-newer-version",
				Message:  "PromQL info: something happened",
				Info:     true,
				Position: &AnnotationPosition{Start: 24, End: 44},
				State:    []byte{1, 2, 3},
			},
			expectedLog: `level=debug msg="annotation has an unknown kind, so it is not merged" kind=kind-from-a-newer-version`,
		},
		"state that can't be decoded": {
			typed: Annotation{
				Kind:     "histogram_quantile_forced_monotonicity",
				Message:  "PromQL info: something happened",
				Info:     true,
				Position: &AnnotationPosition{Start: 24, End: 44},
				State:    []byte{0xff},
			},
			expectedLog: `level=debug msg="failed to decode annotation state, so it is not merged" kind=histogram_quantile_forced_monotonicity err=`,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			encoded := Annotations{Typed: []Annotation{testCase.typed, testCase.typed}}
			logs := &bytes.Buffer{}

			warnings, infos := encoded.Decode(log.NewLogfmtLogger(logs)).AsStrings(testQuery, 0, 0)
			require.Empty(t, warnings)
			require.Equal(t, []string{"PromQL info: something happened (1:25)"}, infos)

			if testCase.expectedLog == "" {
				require.Empty(t, logs.String())
			} else {
				require.Contains(t, logs.String(), testCase.expectedLog)
			}
		})
	}
}

func TestRegisterAnnotationKind(t *testing.T) {
	t.Run("kind registered outside this package", func(t *testing.T) {
		annos := annotationsOf(
			&testCountingAnnotation{count: 2, pos: quantilePosition},
			&testCountingAnnotation{count: 3, pos: quantilePosition},
		)

		firstShard := EncodeAnnotations(annos, testQuery)
		secondShard := EncodeAnnotations(annotationsOf(&testCountingAnnotation{count: 4, pos: quantilePosition}), testQuery)

		var decoded annotations.Annotations
		decoded.Merge(firstShard.Decode(log.NewNopLogger()))
		decoded.Merge(secondShard.Decode(log.NewNopLogger()))

		warnings, infos := decoded.AsStrings(testQuery, 0, 0)
		require.Equal(t, []string{"PromQL warning: counted (9 times) (1:58)"}, warnings)
		require.Empty(t, infos)
	})

	t.Run("duplicate name", func(t *testing.T) {
		require.PanicsWithValue(t, `RegisterAnnotationKind already registered kind "histogram_quantile_forced_monotonicity"`, func() {
			RegisterAnnotationKind(annotations.HistogramQuantileForcedMonotonicityKind, testCountingKind{})
		})
	})

	t.Run("empty name", func(t *testing.T) {
		require.PanicsWithValue(t, "RegisterAnnotationKind called with an empty name", func() {
			RegisterAnnotationKind("", testCountingKind{})
		})
	})
}

func init() {
	RegisterAnnotationKind(testCountingKindName, testCountingKind{})
}

func annotationsOf(errs ...error) annotations.Annotations {
	annos := annotations.Annotations{}
	for _, err := range errs {
		annos.Add(err)
	}
	return annos
}

// testCountingAnnotation is a mergeable kind of annotation defined outside the annotations
// package, like the ones that Mimir extensions can define.
type testCountingAnnotation struct {
	count           uint64
	pos             posrange.PositionRange
	detailsStripped bool
}

var _ NamedAnnotation = (*testCountingAnnotation)(nil)

const testCountingKindName = "test_counting"

var errTestCounting = fmt.Errorf("%w: counted", annotations.PromQLWarning)

func (a *testCountingAnnotation) AnnotationKind() string { return testCountingKindName }

func (a *testCountingAnnotation) Error() string { return errTestCounting.Error() }
func (a *testCountingAnnotation) Unwrap() error { return errTestCounting }

func (a *testCountingAnnotation) Render(query string) string {
	// Like the annotations in the annotations package, the message alone is rendered without a query.
	if query == "" {
		return a.Error()
	}
	if a.detailsStripped {
		return fmt.Sprintf("%s (%s)", a.Error(), a.pos.StartPosInput(query, 0))
	}
	return fmt.Sprintf("%s (%d times) (%s)", a.Error(), a.count, a.pos.StartPosInput(query, 0))
}

func (a *testCountingAnnotation) Merge(other error) error {
	var o *testCountingAnnotation
	if !errors.As(other, &o) {
		return a.WithoutDetails() // See annotations.Error.
	}
	if a.detailsStripped || o.detailsStripped {
		return a.WithoutDetails()
	}
	return &testCountingAnnotation{count: a.count + o.count, pos: a.pos}
}

func (a *testCountingAnnotation) WithoutDetails() error {
	return &testCountingAnnotation{pos: a.pos, detailsStripped: true}
}

func (a *testCountingAnnotation) GetPosition() posrange.PositionRange { return a.pos }

type testCountingKind struct{}

func (testCountingKind) Encode(err error) ([]byte, bool) {
	var a *testCountingAnnotation
	if !errors.As(err, &a) {
		return nil, false
	}
	// The count is 0 when the details are stripped, as no annotation has a count of 0 otherwise.
	return binary.AppendUvarint(nil, a.count), true
}

func (testCountingKind) Decode(_ string, pos posrange.PositionRange, state []byte) (annotations.Error, error) {
	count, n := binary.Uvarint(state)
	if n <= 0 {
		return nil, errors.New("invalid state")
	}
	return &testCountingAnnotation{count: count, pos: pos, detailsStripped: count == 0}, nil
}

// testNamedAnnotation names a kind, but no registered kind encodes it, so it is encoded with only
// its message and position.
type testNamedAnnotation struct {
	kind string
	pos  posrange.PositionRange
}

var _ NamedAnnotation = (*testNamedAnnotation)(nil)

var errTestNamed = fmt.Errorf("%w: named", annotations.PromQLWarning)

func (a *testNamedAnnotation) Error() string          { return errTestNamed.Error() }
func (a *testNamedAnnotation) Unwrap() error          { return errTestNamed }
func (a *testNamedAnnotation) AnnotationKind() string { return a.kind }

func (a *testNamedAnnotation) Render(query string) string {
	return fmt.Sprintf("%s (%s)", a.Error(), a.pos.StartPosInput(query, 0))
}

func (a *testNamedAnnotation) Merge(error) error                   { return a }
func (a *testNamedAnnotation) GetPosition() posrange.PositionRange { return a.pos }
func (a *testNamedAnnotation) WithoutDetails() error               { return a }
