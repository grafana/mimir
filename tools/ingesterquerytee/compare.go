// SPDX-License-Identifier: AGPL-3.0-only

package ingesterquerytee

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"math"
	"reflect"
	"slices"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/histogram"
	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/querier/batch"
	storagechunk "github.com/grafana/mimir/pkg/storage/chunk"
)

var errMismatch = errors.New("responses differ")
var errNoComparableSamples = errors.New("query range is entirely outside the comparison window")

// errBeyondRetention is for QueryStream responses that differ only in samples just past the retention period.
var errBeyondRetention = errors.New("responses differ beyond the retention period")

func comparable(method string) bool {
	switch method {
	case "QueryStream", "QueryExemplars", "LabelNames", "LabelValues", "MetricsForLabelMatchers", "MetricsMetadata", "LabelNamesAndValues", "LabelValuesCardinality", "ActiveSeries", "SearchLabelNames", "SearchLabelValues":
		return true
	default:
		return false
	}
}

func compareResponses(method string, req frame, primary, shadow []frame, cfg Config, now time.Time) (err error) {
	backend := "request"
	defer func() {
		if recover() != nil {
			err = errors.New("invalid comparison response")
		}
		if err != nil && !errors.Is(err, errMismatch) && !errors.Is(err, errResponseLimit) && !errors.Is(err, errBeyondRetention) && !errors.Is(err, errNoComparableSamples) {
			err = &comparisonError{backend: backend, err: err}
		}
	}()
	if method == "QueryStream" {
		var query client.QueryRequest
		if err := query.Unmarshal(req); err != nil {
			return err
		}
		if cfg.SkipRecentSamples > 0 && query.StartTimestampMs > queryComparisonEnd(&query, cfg, now) {
			return errNoComparableSamples
		}
		backend = "primary"
		a, err := querySamples(primary, &query, cfg, now)
		if err != nil {
			return err
		}
		backend = "shadow"
		b, err := querySamples(shadow, &query, cfg, now)
		if err != nil {
			return err
		}
		backend = "comparison"
		if !equalSamples(a, b) {
			mismatch := describeSampleMismatch(a, b)
			mismatch.items = sampleDifferences(a, b)
			return mismatch
		}
		if from, to := retentionEdge(cfg, now); cfg.RetentionPeriod <= 0 || query.StartTimestampMs >= to || query.EndTimestampMs < from {
			return nil
		}
		// Ingesters delete a block past the retention once it was also written longer than the retention ago, and
		// the ones written by early compactions follow restarts and ring changes, so their samples there differ.
		all := cfg
		all.RetentionPeriod = 0
		backend = "primary"
		if a, err = querySamples(primary, &query, all, now); err != nil {
			return err
		}
		backend = "shadow"
		if b, err = querySamples(shadow, &query, all, now); err != nil {
			return err
		}
		if !equalSamples(a, b) {
			return errBeyondRetention
		}
		return nil
	}
	backend = "primary"
	a, err := responseItems(method, req, primary)
	if err != nil {
		return err
	}
	backend = "shadow"
	b, err := responseItems(method, req, shadow)
	if err != nil {
		return err
	}
	backend = "comparison"
	if !slices.Equal(a, b) {
		return &mismatchError{fields: []any{"primary_items", len(a), "shadow_items", len(b)}, items: itemDifference(a, b)}
	}
	return nil
}

func metadataResponseReachedLimit(request *client.MetricsMetadataRequest, metadata []*mimirpb.MetricMetadata) bool {
	// The deprecated single-metric filter ignores the family limit.
	checkFamilies := request.Limit > 0 && (len(request.MetricNames) > 0 || request.GetMetric() == "")
	if !checkFamilies && request.LimitPerMetric <= 0 {
		return false
	}

	families := make(map[string]int32)
	seen := make(map[mimirpb.MetricMetadata]struct{})
	for _, entry := range metadata {
		name := entry.GetMetricFamilyName()
		if request.LimitPerMetric <= 0 {
			families[name] = 0
			continue
		}
		// Repeated requested names can return the same metadata more than once.
		if _, exists := seen[*entry]; exists {
			continue
		}
		seen[*entry] = struct{}{}
		families[name]++
		if families[name] >= request.LimitPerMetric {
			return true
		}
	}
	if !checkFamilies {
		return false
	}
	if len(request.MetricNames) == 0 {
		return int64(len(families)) >= int64(request.Limit)
	}

	// The ingester counts each requested occurrence of a family found in storage.
	var matched int32
	for _, name := range request.MetricNames {
		if _, exists := families[name]; exists {
			matched++
			if matched >= request.Limit {
				return true
			}
		}
	}
	return false
}

// itemDifference returns the items of a or b that the other doesn't have, as many times as they are missing.
func itemDifference(a, b []string) map[string]int {
	counts := map[string]int{}
	for _, item := range a {
		counts[item]++
	}
	for _, item := range b {
		counts[item]--
	}
	for item, count := range counts {
		if count == 0 {
			delete(counts, item)
		}
	}
	return counts
}

type comparisonError struct {
	backend string
	err     error
}

func (e *comparisonError) Error() string { return e.err.Error() }
func (e *comparisonError) Unwrap() error { return e.err }

type sampleKey struct{ timestamp, startTimestamp int64 }
type sampleDigest [sha256.Size]byte
type normalizedSample struct {
	digest sampleDigest
	hint   histogram.CounterResetHint
}
type samplesBySeries map[string]map[sampleKey]normalizedSample

func equalSample(a, b normalizedSample) bool {
	return a.digest == b.digest && (a.hint == b.hint || a.hint == histogram.UnknownCounterReset || b.hint == histogram.UnknownCounterReset)
}

type mismatchError struct {
	fields     []any
	difference *sampleDifference
	// The differing items of a comparison of items, by how many more the primary has, or sampleDifferences.
	items map[string]int
}

func (*mismatchError) Error() string { return errMismatch.Error() }
func (*mismatchError) Unwrap() error { return errMismatch }

const sampleValueDifference = 2

// sampleDifferences returns the samples of a or b that the other doesn't have, keyed by series and timestamps, as 1 when
// the shadow misses them, -1 when only the shadow has them, and 2 when their values differ.
func sampleDifferences(a, b samplesBySeries) map[string]int {
	differences := map[string]int{}
	key := func(labels string, sample sampleKey) string {
		return labels + string(binary.LittleEndian.AppendUint64(binary.LittleEndian.AppendUint64(nil, uint64(sample.timestamp)), uint64(sample.startTimestamp)))
	}
	for labels, samples := range a {
		for k, sample := range samples {
			if other, exists := b[labels][k]; !exists {
				differences[key(labels, k)] = 1
			} else if !equalSample(sample, other) {
				differences[key(labels, k)] = sampleValueDifference
			}
		}
	}
	for labels, samples := range b {
		for k := range samples {
			if _, exists := a[labels][k]; !exists {
				differences[key(labels, k)] = -1
			}
		}
	}
	return differences
}

// differences returns the items or samples of the responses that differ, as itemDifference or sampleDifferences.
func differences(method string, req frame, primary, shadow []frame, cfg Config, start time.Time) (map[string]int, error) {
	if method != "QueryStream" {
		a, err := responseItems(method, req, primary)
		if err != nil {
			return nil, err
		}
		b, err := responseItems(method, req, shadow)
		if err != nil {
			return nil, err
		}
		return itemDifference(a, b), nil
	}
	var query client.QueryRequest
	if err := query.Unmarshal(req); err != nil {
		return nil, err
	}
	a, err := querySamples(primary, &query, cfg, start)
	if err != nil {
		return nil, err
	}
	b, err := querySamples(shadow, &query, cfg, start)
	if err != nil {
		return nil, err
	}
	return sampleDifferences(a, b), nil
}

func describeSampleMismatch(a, b samplesBySeries) *mismatchError {
	var primaryLabels, shadowLabels, primarySamples, shadowSamples int
	var missingSeries, extraSeries, missingSamples, extraSamples, differentValues int
	labelCount := func(key string) int {
		data := []byte(key)
		count := 0
		for len(data) > 0 {
			for range 2 {
				n, size := binary.Uvarint(data)
				data = data[size+int(n):]
			}
			count++
		}
		return count
	}
	for labels, samples := range a {
		primaryLabels += labelCount(labels)
		primarySamples += len(samples)
		other, exists := b[labels]
		if !exists {
			missingSeries++
		}
		for key, sample := range samples {
			otherSample, exists := other[key]
			if !exists {
				missingSamples++
			} else if !equalSample(sample, otherSample) {
				differentValues++
			}
		}
	}
	for labels, samples := range b {
		shadowLabels += labelCount(labels)
		shadowSamples += len(samples)
		other, exists := a[labels]
		if !exists {
			extraSeries++
		}
		for key := range samples {
			if _, exists := other[key]; !exists {
				extraSamples++
			}
		}
	}
	return &mismatchError{difference: firstSampleDifference(a, b), fields: []any{
		"primary_series", len(a), "shadow_series", len(b),
		"primary_labels", primaryLabels, "shadow_labels", shadowLabels,
		"primary_samples", primarySamples, "shadow_samples", shadowSamples,
		"series_missing_from_shadow", missingSeries, "series_extra_in_shadow", extraSeries,
		"samples_missing_from_shadow", missingSamples, "samples_extra_in_shadow", extraSamples,
		"samples_with_different_values", differentValues,
	}}
}

func equalSamples(a, b samplesBySeries) bool {
	if len(a) != len(b) {
		return false
	}
	for labels, samples := range a {
		other, exists := b[labels]
		if !exists || len(samples) != len(other) {
			return false
		}
		for key, sample := range samples {
			otherSample, exists := other[key]
			if !exists || !equalSample(sample, otherSample) {
				return false
			}
		}
	}
	return true
}

// sampleIdentity identifies the same value in a raw chunk and in the merged output.
type sampleIdentity struct {
	timestamp int64
	kind      chunkenc.ValueType
	digest    sampleDigest
}

func normalizeSample(it chunkenc.Iterator, kind chunkenc.ValueType) normalizedSample {
	if kind == chunkenc.ValFloat {
		_, v := it.At()
		return normalizedSample{digest: digestValue(struct{ Value float64 }{v})}
	}

	_, h := it.AtFloatHistogram(nil)
	// Compaction must not mutate iterator-owned slices.
	h = h.Copy()
	hint := h.CounterResetHint
	if hint != histogram.GaugeType {
		h.CounterResetHint = histogram.UnknownCounterReset
	}
	return normalizedSample{digest: digestValue(h.Compact(0)), hint: hint}
}

func queryComparisonEnd(req *client.QueryRequest, cfg Config, start time.Time) int64 {
	if cfg.SkipRecentSamples > 0 {
		return min(req.EndTimestampMs, start.Add(-cfg.SkipRecentSamples).UnixMilli())
	}
	return req.EndTimestampMs
}

// retentionEdge is the range of samples that only some of the ingesters' in-order blocks past the retention hold:
// from -retention-edge before the retention to the retention, from which both have all of their samples.
func retentionEdge(cfg Config, now time.Time) (from, to int64) {
	return now.Add(-cfg.RetentionPeriod - cfg.RetentionEdge).UnixMilli(), now.Add(-cfg.RetentionPeriod).UnixMilli()
}

func querySamples(frames []frame, req *client.QueryRequest, cfg Config, now time.Time) (out samplesBySeries, err error) {
	// Corrupt chunk bytes must fail the comparison rather than terminate the proxy.
	defer func() {
		if recover() != nil {
			out = nil
			err = errors.New("invalid query chunk")
		}
	}()
	out = samplesBySeries{}
	if len(frames) == 0 {
		return out, nil
	}
	type capturedSeries struct {
		key             string
		labels          promlabels.Labels
		chunks          []storagechunk.Chunk
		startTimestamps map[sampleIdentity]int64
	}
	var series []capturedSeries
	ended, count := false, 0
	for _, f := range frames {
		var msg client.QueryStreamResponse
		if err := msg.Unmarshal(f); err != nil {
			return nil, err
		}
		if len(msg.StreamingSeries) > 0 && ended {
			return nil, errors.New("series after end marker")
		}
		if len(msg.StreamingSeries) > 0 && len(msg.StreamingSeriesChunks) > 0 {
			return nil, errors.New("mixed series and chunks")
		}
		for _, s := range msg.StreamingSeries {
			if len(series) >= cfg.MaxSamples {
				return nil, errResponseLimit
			}
			if s.ChunkCount < 0 {
				return nil, errors.New("negative chunk count")
			}
			key := labelKey(s.Labels)
			if _, exists := out[key]; exists {
				return nil, errors.New("duplicate series")
			}
			out[key] = map[sampleKey]normalizedSample{}
			series = append(series, capturedSeries{key: key, labels: mimirpb.FromLabelAdaptersToLabels(s.Labels)})
		}
		if msg.IsEndOfSeriesStream {
			if ended {
				return nil, errors.New("duplicate end marker")
			}
			ended = true
		}
		for _, s := range msg.StreamingSeriesChunks {
			if !ended || s.SeriesIndex >= uint64(len(series)) {
				return nil, errors.New("invalid series index or missing end marker")
			}
			for _, w := range s.Chunks {
				if w.Encoding < 4 || w.Encoding > 9 {
					return nil, errors.New("unsupported chunk encoding")
				}
				c, err := chunkenc.FromData(chunkenc.Encoding(w.Encoding-3), w.Data)
				if err != nil {
					return nil, err
				}
				item := &series[s.SeriesIndex]
				// Raw samples still consume the limit even when merging removes duplicates.
				it := c.Iterator(nil)
				for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
					count++
					if count > cfg.MaxSamples {
						return nil, errResponseLimit
					}
					if st := it.AtST(); st != 0 {
						if item.startTimestamps == nil {
							item.startTimestamps = make(map[sampleIdentity]int64)
						}
						id := sampleIdentity{it.AtT(), typ, normalizeSample(it, typ).digest}
						// When duplicate values tie, prefer the latest known start timestamp
						// so equivalent chunk orders produce the same result.
						if previous, ok := item.startTimestamps[id]; !ok || st > previous {
							item.startTimestamps[id] = st
						}
					}
				}
				if err := it.Err(); err != nil {
					return nil, err
				}
				decoded, err := storagechunk.NewForEncoding(storagechunk.Encoding(w.Encoding))
				if err != nil {
					return nil, err
				}
				if err = decoded.UnmarshalFromBuf(w.Data); err != nil {
					return nil, err
				}
				item.chunks = append(item.chunks, storagechunk.NewChunk(item.labels, decoded, model.Time(w.StartTimestampMs), model.Time(w.EndTimestampMs)))
			}
		}
	}
	if !ended {
		return nil, errors.New("incomplete query stream")
	}
	end := queryComparisonEnd(req, cfg, now)
	edgeFrom, edgeTo := int64(math.MaxInt64), int64(math.MinInt64)
	if cfg.RetentionPeriod > 0 {
		edgeFrom, edgeTo = retentionEdge(cfg, now)
	}
	for _, s := range series {
		if len(s.chunks) == 0 {
			delete(out, s.key)
			continue
		}
		// QueryStream chunks can overlap; comparisons must use the querier's conflict resolution.
		it := batch.NewChunkMergeIterator(nil, s.labels, s.chunks)
		for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
			timestamp := it.AtT()
			if timestamp < req.StartTimestampMs || timestamp > end || (timestamp >= edgeFrom && timestamp < edgeTo) {
				continue
			}
			sample := normalizeSample(it, typ)
			// The batch merger drops start timestamps. Recover one only from a raw
			// sample that matches the selected value and type.
			st := s.startTimestamps[sampleIdentity{timestamp, typ, sample.digest}]
			key := sampleKey{timestamp, st}
			if previous, exists := out[s.key][key]; exists {
				if !equalSample(previous, sample) {
					return nil, errors.New("conflicting duplicate sample")
				}
				if sample.hint == histogram.UnknownCounterReset {
					sample.hint = previous.hint
				}
			}
			out[s.key][key] = sample
		}
		if err := it.Err(); err != nil {
			return nil, err
		}
		if len(out[s.key]) == 0 {
			delete(out, s.key)
		}
	}
	return out, nil
}

func labelKey(labels []mimirpb.LabelAdapter) string {
	labels = slices.Clone(labels)
	slices.SortFunc(labels, func(a, b mimirpb.LabelAdapter) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Value, b.Value))
	})
	var data []byte
	for _, label := range labels {
		data = binary.AppendUvarint(data, uint64(len(label.Name)))
		data = append(data, label.Name...)
		data = binary.AppendUvarint(data, uint64(len(label.Value)))
		data = append(data, label.Value...)
	}
	return string(data)
}

func digestValue(v any) sampleDigest {
	h := sha256.New()
	hashValue(h, reflect.ValueOf(v))
	var digest sampleDigest
	copy(digest[:], h.Sum(nil))
	return digest
}

// Length prefixes preserve distinctions between adjacent strings, fields and slices.
// Float bits also retain stale NaNs, infinities and signed zero without JSON encoding.
func hashValue(h hash.Hash, v reflect.Value) {
	put := func(n uint64) { var b [8]byte; binary.LittleEndian.PutUint64(b[:], n); _, _ = h.Write(b[:]) }
	if v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	put(uint64(v.Kind()))
	switch v.Kind() {
	case reflect.Struct:
		put(uint64(v.NumField()))
		for i := 0; i < v.NumField(); i++ {
			hashValue(h, v.Field(i))
		}
	case reflect.Slice, reflect.Array:
		put(uint64(v.Len()))
		for i := 0; i < v.Len(); i++ {
			hashValue(h, v.Index(i))
		}
	case reflect.Float64:
		put(math.Float64bits(v.Float()))
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		put(uint64(v.Int()))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		put(v.Uint())
	case reflect.String:
		put(uint64(v.Len()))
		_, _ = h.Write([]byte(v.String()))
	default:
		panic(fmt.Sprintf("unsupported comparison type %s", v.Kind()))
	}
}

func responseItems(method string, req frame, frames []frame) ([]string, error) {
	switch method {
	case "LabelNames", "LabelValues", "MetricsForLabelMatchers", "MetricsMetadata", "QueryExemplars":
		if len(frames) != 1 {
			return nil, errors.New("invalid unary response count")
		}
	}
	items := make([]string, 0)
	ordered := method == "SearchLabelNames" || method == "SearchLabelValues"
	add := func(v any) { d := digestValue(v); items = append(items, string(d[:])) }
	var warnings []string
	for _, f := range frames {
		var msg proto.Message
		switch method {
		case "LabelNames":
			msg = &client.LabelNamesResponse{}
		case "LabelValues":
			msg = &client.LabelValuesResponse{}
		case "MetricsForLabelMatchers":
			msg = &client.MetricsForLabelMatchersResponse{}
		case "MetricsMetadata":
			msg = &client.MetricsMetadataResponse{}
		case "QueryExemplars":
			msg = &client.ExemplarQueryResponse{}
		case "LabelNamesAndValues":
			msg = &client.LabelNamesAndValuesResponse{}
		case "LabelValuesCardinality":
			msg = &client.LabelValuesCardinalityResponse{}
		case "ActiveSeries":
			msg = &client.ActiveSeriesResponse{}
		case "SearchLabelNames", "SearchLabelValues":
			msg = &client.SearchResultBatch{}
		default:
			return nil, errors.New("unsupported comparison method")
		}
		if err := proto.Unmarshal(f, msg); err != nil {
			return nil, err
		}
		switch r := msg.(type) {
		case *client.LabelNamesResponse:
			var request client.LabelNamesRequest
			if request.Unmarshal(req) == nil && request.Limit > 0 && int64(len(r.LabelNames)) >= int64(request.Limit) {
				return nil, errResponseLimit
			}
			for _, name := range r.LabelNames {
				add(name)
			}
		case *client.LabelValuesResponse:
			var request client.LabelValuesRequest
			if request.Unmarshal(req) == nil && request.Limit > 0 && int64(len(r.LabelValues)) >= int64(request.Limit) {
				return nil, errResponseLimit
			}
			for _, value := range r.LabelValues {
				add(value)
			}
		case *client.MetricsForLabelMatchersResponse:
			var request client.MetricsForLabelMatchersRequest
			if request.Unmarshal(req) == nil && request.Limit > 0 && int64(len(r.Metric)) >= int64(request.Limit) {
				return nil, errResponseLimit
			}
			for _, metric := range r.Metric {
				add(labelKey(metric.Labels))
			}
		case *client.MetricsMetadataResponse:
			var request client.MetricsMetadataRequest
			if request.Unmarshal(req) == nil && metadataResponseReachedLimit(&request, r.Metadata) {
				return nil, errResponseLimit
			}
			for _, md := range r.Metadata {
				add(md)
			}
		case *client.ExemplarQueryResponse:
			for _, series := range r.Timeseries {
				for _, exemplar := range series.Exemplars {
					add(struct {
						Series, Labels string
						Timestamp      int64
						Value          float64
					}{labelKey(series.Labels), labelKey(exemplar.Labels), exemplar.TimestampMs, exemplar.Value})
				}
			}
		case *client.LabelNamesAndValuesResponse:
			for _, label := range r.Items {
				for _, value := range label.Values {
					add(struct{ Name, Value string }{label.LabelName, value})
				}
			}
		case *client.LabelValuesCardinalityResponse:
			for _, label := range r.Items {
				for value, count := range label.LabelValueSeries {
					add(struct {
						Name, Value string
						Count       uint64
					}{label.LabelName, value, count})
				}
			}
		case *client.ActiveSeriesResponse:
			if len(r.BucketCount) != 0 && len(r.BucketCount) != len(r.Metric) {
				return nil, errors.New("invalid active series bucket counts")
			}
			for i, metric := range r.Metric {
				var count uint64
				if len(r.BucketCount) > 0 {
					count = r.BucketCount[i]
				}
				add(struct {
					Labels     string
					Count      uint64
					HasBuckets uint8
				}{labelKey(metric.Labels), count, uint8(min(len(r.BucketCount), 1))})
			}
		case *client.SearchResultBatch:
			for _, result := range r.Results {
				// Retry differences use item identity, so include rank across the whole stream.
				add(struct {
					Rank   int
					Result client.SearchResultBatch_Result
				}{len(items), result})
			}
			warnings = append(warnings, r.Warnings...)
		}
	}
	if !ordered {
		slices.Sort(items)
	} else {
		slices.Sort(warnings)
		for _, warning := range warnings {
			add(warning)
		}
	}
	return items, nil
}
