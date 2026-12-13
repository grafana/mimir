// SPDX-License-Identifier: AGPL-3.0-only

package globalerror

import (
	"errors"
	"fmt"
	"testing"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/stretchr/testify/require"
)

func TestMapNativeHistogramErr(t *testing.T) {
	testCases := []struct {
		name   string
		err    error
		wantID ID
		wantOK bool
	}{
		{
			name:   "count mismatch",
			err:    fmt.Errorf("wrapped: %w", histogram.ErrHistogramCountMismatch),
			wantID: NativeHistogramCountMismatch,
			wantOK: true,
		},
		{
			name:   "count not big enough",
			err:    histogram.ErrHistogramCountNotBigEnough,
			wantID: NativeHistogramCountNotBigEnough,
			wantOK: true,
		},
		{
			name:   "negative count",
			err:    fmt.Errorf("observation count is -1: %w", histogram.ErrHistogramNegativeCount),
			wantID: NativeHistogramNegativeCount,
			wantOK: true,
		},
		{
			name:   "negative bucket count",
			err:    histogram.ErrHistogramNegativeBucketCount,
			wantID: NativeHistogramNegativeBucketCount,
			wantOK: true,
		},
		{
			name:   "span negative offset",
			err:    histogram.ErrHistogramSpanNegativeOffset,
			wantID: NativeHistogramSpanNegativeOffset,
			wantOK: true,
		},
		{
			name:   "spans buckets mismatch",
			err:    histogram.ErrHistogramSpansBucketsMismatch,
			wantID: NativeHistogramSpansBucketsMismatch,
			wantOK: true,
		},
		{
			name:   "span index out of range",
			err:    histogram.ErrHistogramSpanIndexOutOfRange,
			wantID: NativeHistogramSpanIndexOutOfRange,
			wantOK: true,
		},
		{
			name:   "exponential schema with custom bounds",
			err:    histogram.ErrHistogramExpSchemaCustomBounds,
			wantID: NativeHistogramExpSchemaCustomBounds,
			wantOK: true,
		},
		{
			name:   "custom buckets mismatch",
			err:    histogram.ErrHistogramCustomBucketsMismatch,
			wantID: NativeHistogramCustomBucketsMismatch,
			wantOK: true,
		},
		{
			name:   "custom buckets invalid",
			err:    histogram.ErrHistogramCustomBucketsInvalid,
			wantID: NativeHistogramCustomBucketsInvalid,
			wantOK: true,
		},
		{
			name:   "custom buckets infinite",
			err:    histogram.ErrHistogramCustomBucketsInfinite,
			wantID: NativeHistogramCustomBucketsInfinite,
			wantOK: true,
		},
		{
			name:   "custom buckets NaN",
			err:    histogram.ErrHistogramCustomBucketsNaN,
			wantID: NativeHistogramCustomBucketsNaN,
			wantOK: true,
		},
		{
			name:   "custom buckets zero count",
			err:    histogram.ErrHistogramCustomBucketsZeroCount,
			wantID: NativeHistogramCustomBucketsZeroCount,
			wantOK: true,
		},
		{
			name:   "custom buckets zero threshold",
			err:    histogram.ErrHistogramCustomBucketsZeroThresh,
			wantID: NativeHistogramCustomBucketsZeroThreshold,
			wantOK: true,
		},
		{
			name:   "custom buckets negative spans",
			err:    histogram.ErrHistogramCustomBucketsNegSpans,
			wantID: NativeHistogramCustomBucketsNegativeSpans,
			wantOK: true,
		},
		{
			name:   "custom buckets negative buckets",
			err:    histogram.ErrHistogramCustomBucketsNegBuckets,
			wantID: NativeHistogramCustomBucketsNegativeBuckets,
			wantOK: true,
		},
		{
			name:   "invalid schema",
			err:    histogram.InvalidSchemaError(99),
			wantID: InvalidSchemaNativeHistogram,
			wantOK: true,
		},
		{
			name:   "unknown schema",
			err:    histogram.UnknownSchemaError(99),
			wantID: InvalidSchemaNativeHistogram,
			wantOK: true,
		},
		{
			name:   "unmapped histogram.Error falls back to InvalidNativeHistogram",
			err:    histogram.ErrHistogramsIncompatibleSchema,
			wantID: InvalidNativeHistogram,
			wantOK: true,
		},
		{
			name:   "non-histogram error is not mapped",
			err:    errors.New("some internal storage error"),
			wantID: "",
			wantOK: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			id, ok := MapNativeHistogramErr(tc.err)
			require.Equal(t, tc.wantOK, ok)
			require.Equal(t, tc.wantID, id)
		})
	}
}
