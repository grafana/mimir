// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"context"
	"math"
	"sort"
	"strings"

	"github.com/grafana/dskit/tenant"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/util"
)

// prePushNHCBToClassicMiddleware removes the label configured with
// -distributor.nhcb-to-classic-conversion-label from every series that carries
// it, and converts the native histograms with custom buckets (NHCB) of those
// series into classic histogram _bucket, _count and _sum series.
//
// Float samples and exponential native histograms stay in the original series.
// NHCB samples that fail validation also stay in the original series, so that
// prePushValidationMiddleware rejects and accounts for them as usual.
func (d *Distributor) prePushNHCBToClassicMiddleware(next PushFunc) PushFunc {
	return WithCleanup(next, func(next PushFunc, ctx context.Context, pushReq *Request) error {
		req, err := pushReq.WriteRequest()
		if err != nil {
			return err
		}

		userID, err := tenant.TenantID(ctx)
		if err != nil {
			return err
		}

		conversionLabel := d.limits.NHCBToClassicConversionLabel(userID)
		if conversionLabel == "" {
			return next(ctx, pushReq)
		}

		var (
			conv            nhcbToClassicConverter
			added           []mimirpb.PreallocTimeseries
			removeTsIndexes []int
		)
		for tsIdx := range req.Timeseries {
			ts := &req.Timeseries[tsIdx]
			if !hasLabelName(ts.Labels, conversionLabel) {
				continue
			}
			ts.RemoveLabel(conversionLabel)

			var empty bool
			added, empty = conv.convert(ts, added)
			if empty {
				removeTsIndexes = append(removeTsIndexes, tsIdx)
			}
		}

		if len(removeTsIndexes) > 0 {
			for _, removeTsIndex := range removeTsIndexes {
				mimirpb.ReusePreallocTimeseries(&req.Timeseries[removeTsIndex])
			}
			req.Timeseries = util.RemoveSliceIndexes(req.Timeseries, removeTsIndexes)
		}
		req.Timeseries = append(req.Timeseries, added...)

		return next(ctx, pushReq)
	})
}

func hasLabelName(lbls []mimirpb.LabelAdapter, name string) bool {
	for _, l := range lbls {
		if l.Name == name {
			return true
		}
	}
	return false
}

// nhcbToClassicConverter holds the state reused across the series of a single
// write request.
type nhcbToClassicConverter struct {
	// bucketIdx maps the upper bound of a classic bucket to the index of its
	// series in the added series, for the series being converted.
	bucketIdx map[float64]int
	buf       []float64
	// h and fh are reused to avoid allocating a histogram per NHCB sample.
	h  histogram.Histogram
	fh histogram.FloatHistogram
}

// convert moves the valid NHCB samples of ts into classic histogram series,
// which it appends to added. It returns the extended added slice, and whether
// ts is left without any samples, in which case the caller must remove it.
//
// The labels of the classic series are deep-copied, because they must remain
// valid after ts is returned to the pool.
func (c *nhcbToClassicConverter) convert(ts *mimirpb.PreallocTimeseries, added []mimirpb.PreallocTimeseries) ([]mimirpb.PreallocTimeseries, bool) {
	var (
		baseName         string
		baseLabels       []mimirpb.LabelAdapter
		countIdx, sumIdx int
		lastCustomValues []float64
	)
	for _, l := range ts.Labels {
		if l.Name == model.MetricNameLabel {
			baseName = l.Value
			break
		}
	}
	if baseName == "" {
		// Leave the series for validation to reject.
		return added, false
	}
	if c.bucketIdx == nil {
		c.bucketIdx = map[float64]int{}
	}
	clear(c.bucketIdx)

	kept := ts.Histograms[:0]
	for _, h := range ts.Histograms {
		if !histogram.IsCustomBucketsSchema(h.Schema) {
			kept = append(kept, h)
			continue
		}

		var nhcb any
		if h.IsFloatHistogram() {
			mimirpb.FromFloatHistogramProtoToFloatHistogramInto(&h, &c.fh)
			nhcb = &c.fh
		} else {
			mimirpb.FromHistogramProtoToHistogramInto(&h, &c.h)
			nhcb = &c.h
		}
		buckets, count, sum, err := histogram.ClassicBucketCounts(nhcb, c.buf)
		if err != nil {
			kept = append(kept, h)
			continue
		}
		c.buf = buckets

		if baseLabels == nil {
			baseLabels = make([]mimirpb.LabelAdapter, len(ts.Labels))
			for i, l := range ts.Labels {
				baseLabels[i] = mimirpb.LabelAdapter{Name: strings.Clone(l.Name), Value: strings.Clone(l.Value)}
			}
			countIdx = len(added)
			sumIdx = countIdx + 1
			added = append(added,
				newClassicHistogramSeries(baseLabels, baseName+histogram.ClassicSuffixCount, "", ts.CreatedTimestamp),
				newClassicHistogramSeries(baseLabels, baseName+histogram.ClassicSuffixSum, "", ts.CreatedTimestamp),
			)
		}

		for i, v := range buckets {
			bound := math.Inf(1)
			if i < len(h.CustomValues) {
				bound = h.CustomValues[i]
			}
			idx, ok := c.bucketIdx[bound]
			if !ok {
				idx = len(added)
				c.bucketIdx[bound] = idx
				added = append(added, newClassicHistogramSeries(baseLabels, baseName+histogram.ClassicSuffixBucket, labels.FormatOpenMetricsFloat(bound), ts.CreatedTimestamp))
			}
			added[idx].Samples = append(added[idx].Samples, mimirpb.Sample{TimestampMs: h.Timestamp, Value: v})
		}
		added[countIdx].Samples = append(added[countIdx].Samples, mimirpb.Sample{TimestampMs: h.Timestamp, Value: count})
		added[sumIdx].Samples = append(added[sumIdx].Samples, mimirpb.Sample{TimestampMs: h.Timestamp, Value: sum})
		lastCustomValues = h.CustomValues
	}

	if baseLabels == nil {
		// Nothing was converted.
		return added, false
	}
	ts.Histograms = kept
	ts.HistogramsUpdated()

	if len(ts.Samples) > 0 || len(ts.Histograms) > 0 {
		// The exemplars can't be attributed to the converted histograms only,
		// so they stay with the remaining samples.
		return added, false
	}

	// Like for classic histograms, attach each exemplar to the series of the
	// bucket its value falls into, based on the most recent bucket layout.
	for _, e := range ts.Exemplars {
		bound := math.Inf(1)
		if i := sort.SearchFloat64s(lastCustomValues, e.Value); i < len(lastCustomValues) {
			bound = lastCustomValues[i]
		}
		idx := c.bucketIdx[bound]
		exemplarLabels := make([]mimirpb.LabelAdapter, len(e.Labels))
		for i, l := range e.Labels {
			exemplarLabels[i] = mimirpb.LabelAdapter{Name: strings.Clone(l.Name), Value: strings.Clone(l.Value)}
		}
		added[idx].Exemplars = append(added[idx].Exemplars, mimirpb.Exemplar{Labels: exemplarLabels, Value: e.Value, TimestampMs: e.TimestampMs})
	}
	return added, true
}

// newClassicHistogramSeries returns a series with baseLabels, the metric name
// set to name, and the le label set to le unless it is empty. The returned
// series shares the label strings of baseLabels, but not the slice.
func newClassicHistogramSeries(baseLabels []mimirpb.LabelAdapter, name, le string, createdTimestamp int64) mimirpb.PreallocTimeseries {
	ts := mimirpb.PreallocTimeseries{TimeSeries: mimirpb.TimeseriesFromPool()}
	for _, l := range baseLabels {
		switch {
		case l.Name == model.MetricNameLabel:
			l.Value = name
		case l.Name == model.BucketLabel && le != "":
			continue
		}
		ts.Labels = append(ts.Labels, l)
	}
	if le != "" {
		ts.Labels = append(ts.Labels, mimirpb.LabelAdapter{Name: model.BucketLabel, Value: le})
	}
	ts.CreatedTimestamp = createdTimestamp
	return ts
}
