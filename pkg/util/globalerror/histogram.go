// SPDX-License-Identifier: AGPL-3.0-only

package globalerror

import (
	"errors"

	"github.com/prometheus/prometheus/model/histogram"
)

func MapNativeHistogramErr(err error) (ID, bool) {
	switch {
	case errors.Is(err, histogram.ErrHistogramCountMismatch):
		return NativeHistogramCountMismatch, true
	case errors.Is(err, histogram.ErrHistogramCountNotBigEnough):
		return NativeHistogramCountNotBigEnough, true
	case errors.Is(err, histogram.ErrHistogramNegativeCount):
		return NativeHistogramNegativeCount, true
	case errors.Is(err, histogram.ErrHistogramNegativeBucketCount):
		return NativeHistogramNegativeBucketCount, true
	case errors.Is(err, histogram.ErrHistogramSpanNegativeOffset):
		return NativeHistogramSpanNegativeOffset, true
	case errors.Is(err, histogram.ErrHistogramSpansBucketsMismatch):
		return NativeHistogramSpansBucketsMismatch, true
	case errors.Is(err, histogram.ErrHistogramSpanIndexOutOfRange):
		return NativeHistogramSpanIndexOutOfRange, true
	case errors.Is(err, histogram.ErrHistogramExpSchemaCustomBounds):
		return NativeHistogramExpSchemaCustomBounds, true
	case errors.Is(err, histogram.ErrHistogramCustomBucketsMismatch):
		return NativeHistogramCustomBucketsMismatch, true
	case errors.Is(err, histogram.ErrHistogramCustomBucketsInvalid):
		return NativeHistogramCustomBucketsInvalid, true
	case errors.Is(err, histogram.ErrHistogramCustomBucketsInfinite):
		return NativeHistogramCustomBucketsInfinite, true
	case errors.Is(err, histogram.ErrHistogramCustomBucketsNaN):
		return NativeHistogramCustomBucketsNaN, true
	case errors.Is(err, histogram.ErrHistogramCustomBucketsZeroCount):
		return NativeHistogramCustomBucketsZeroCount, true
	case errors.Is(err, histogram.ErrHistogramCustomBucketsZeroThresh):
		return NativeHistogramCustomBucketsZeroThreshold, true
	case errors.Is(err, histogram.ErrHistogramCustomBucketsNegSpans):
		return NativeHistogramCustomBucketsNegativeSpans, true
	case errors.Is(err, histogram.ErrHistogramCustomBucketsNegBuckets):
		return NativeHistogramCustomBucketsNegativeBuckets, true
	case errors.Is(err, histogram.ErrHistogramsInvalidSchema), errors.Is(err, histogram.ErrHistogramsUnknownSchema):
		return InvalidSchemaNativeHistogram, true
	default:
		var histErr histogram.Error
		if errors.As(err, &histErr) {
			return InvalidNativeHistogram, true
		}
		return "", false
	}
}
