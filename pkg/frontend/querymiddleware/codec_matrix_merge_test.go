// SPDX-License-Identifier: AGPL-3.0-only

package querymiddleware

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirpb"
)

// matrixMergeReference is the original (pre-optimization) implementation of matrixMerge.
// It is kept here as the oracle for the differential tests and as the baseline in benchmarks.
func matrixMergeReference(resps []*PrometheusResponse) []SampleStream {
	output := map[string]*SampleStream{}
	for _, resp := range resps {
		if resp.Data == nil {
			continue
		}
		for _, stream := range resp.Data.Result {
			metric := mimirpb.FromLabelAdaptersToKeyString(stream.Labels)
			existing, ok := output[metric]
			if !ok {
				existing = &SampleStream{
					Labels: stream.Labels,
				}
			}
			if len(existing.Samples) > 0 && len(stream.Samples) > 0 {
				existingEndTs := existing.Samples[len(existing.Samples)-1].TimestampMs
				if existingEndTs == stream.Samples[0].TimestampMs {
					stream.Samples = stream.Samples[1:]
				} else if existingEndTs > stream.Samples[0].TimestampMs {
					stream.Samples = sliceFloatSamples(stream.Samples, existingEndTs)
				}
			}
			existing.Samples = append(existing.Samples, stream.Samples...)

			if len(existing.Histograms) > 0 && len(stream.Histograms) > 0 {
				existingEndTs := existing.Histograms[len(existing.Histograms)-1].TimestampMs
				if existingEndTs == stream.Histograms[0].TimestampMs {
					stream.Histograms = stream.Histograms[1:]
				} else if existingEndTs > stream.Histograms[0].TimestampMs {
					stream.Histograms = sliceHistogramSamples(stream.Histograms, existingEndTs)
				}
			}
			existing.Histograms = append(existing.Histograms, stream.Histograms...)

			output[metric] = existing
		}
	}

	result := make([]SampleStream, 0, len(output))
	for _, s := range output {
		result = append(result, *s)
	}

	slices.SortFunc(result, func(a, b SampleStream) int {
		return mimirpb.CompareLabelAdapters(a.Labels, b.Labels)
	})

	return result
}

// buildSplitResponses builds `splits` responses over the same `numSeries` series (sorted by labels,
// like real query results), each holding `samplesPerSplit` float samples at a 60s step. If overlap is
// true each split repeats the last sample of the previous one, as split-by-interval results do.
func buildSplitResponses(numSeries, splits, samplesPerSplit int, overlap bool) []*PrometheusResponse {
	const step = int64(60_000)

	resps := make([]*PrometheusResponse, 0, splits)
	next := int64(0)
	for s := 0; s < splits; s++ {
		start := next
		if overlap && s > 0 {
			start -= step
		}
		result := make([]SampleStream, 0, numSeries)
		for i := 0; i < numSeries; i++ {
			samples := make([]mimirpb.FloatSample, 0, samplesPerSplit+1)
			for ts := start; ts < start+int64(samplesPerSplit)*step; ts += step {
				samples = append(samples, mimirpb.FloatSample{TimestampMs: ts, Value: float64(i) + float64(ts)})
			}
			result = append(result, SampleStream{
				Labels: []mimirpb.LabelAdapter{
					{Name: "__name__", Value: "http_requests_total"},
					{Name: "instance", Value: fmt.Sprintf("host-%06d:9090", i)},
					{Name: "job", Value: "api-server"},
					{Name: "pod", Value: fmt.Sprintf("api-server-%06d-abcde", i)},
				},
				Samples: samples,
			})
		}
		next = start + int64(samplesPerSplit)*step
		resps = append(resps, &PrometheusResponse{
			Status: statusSuccess,
			Data:   &PrometheusData{ResultType: "matrix", Result: result},
		})
	}
	return resps
}

func BenchmarkMatrixMerge(b *testing.B) {
	cases := []struct {
		name            string
		series, splits  int
		samplesPerSplit int
		overlap         bool
	}{
		{"single_response/1000series_1440samples", 1000, 1, 1440, false},
		{"single_response/10000series_120samples", 10000, 1, 120, false},
		{"4splits/1000series_360samples", 1000, 4, 360, false},
		{"4splits_overlap/1000series_360samples", 1000, 4, 360, true},
		{"7splits_overlap/5000series_144samples", 5000, 7, 144, true},
	}

	impls := []struct {
		name string
		fn   func([]*PrometheusResponse) []SampleStream
	}{
		{"reference", matrixMergeReference},
		{"current", matrixMerge},
	}

	for _, tc := range cases {
		resps := buildSplitResponses(tc.series, tc.splits, tc.samplesPerSplit, tc.overlap)
		for _, impl := range impls {
			b.Run(tc.name+"/"+impl.name, func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					out := impl.fn(resps)
					if len(out) != tc.series {
						b.Fatalf("unexpected series count %d", len(out))
					}
				}
			})
		}
	}
}

// randomMatrixResponses builds responses with shuffled series order, partially overlapping series sets,
// float and histogram samples, and arbitrary overlaps, to compare matrixMerge against the reference.
func randomMatrixResponses(rnd *rand.Rand, shuffle bool) []*PrometheusResponse {
	numResps := 1 + rnd.Intn(4)
	numSeries := rnd.Intn(8)
	resps := make([]*PrometheusResponse, 0, numResps)

	ts := int64(0)
	for r := 0; r < numResps; r++ {
		var result []SampleStream
		for s := 0; s < numSeries; s++ {
			if r > 0 && rnd.Intn(4) == 0 {
				continue // Series missing from this response.
			}
			st := SampleStream{Labels: []mimirpb.LabelAdapter{{Name: "__name__", Value: "m"}, {Name: "i", Value: fmt.Sprintf("%d", s)}}}
			start := ts - int64(rnd.Intn(3)) // Possible overlap of 0-2 samples with the previous response.
			for k := 0; k < rnd.Intn(6); k++ {
				st.Samples = append(st.Samples, mimirpb.FloatSample{TimestampMs: start + int64(k), Value: float64(k)})
			}
			if rnd.Intn(3) == 0 {
				for k := 0; k < rnd.Intn(4); k++ {
					fh := histogram.FloatHistogram{Count: float64(k), Sum: float64(k)}
					st.Histograms = append(st.Histograms, mimirpb.FloatHistogramPair{TimestampMs: start + int64(k), Histogram: mimirpb.FloatHistogramFromPrometheusModel(&fh)})
				}
			}
			result = append(result, st)
		}
		if shuffle {
			rnd.Shuffle(len(result), func(i, j int) { result[i], result[j] = result[j], result[i] })
		}
		ts += 5
		resps = append(resps, &PrometheusResponse{Status: statusSuccess, Data: &PrometheusData{ResultType: "matrix", Result: result}})
	}
	return resps
}

func cloneResponses(in []*PrometheusResponse) []*PrometheusResponse {
	out := make([]*PrometheusResponse, 0, len(in))
	for _, r := range in {
		c := &PrometheusResponse{Status: r.Status, Data: &PrometheusData{ResultType: r.Data.ResultType}}
		for _, s := range r.Data.Result {
			c.Data.Result = append(c.Data.Result, SampleStream{
				Labels:     slices.Clone(s.Labels),
				Samples:    slices.Clone(s.Samples),
				Histograms: slices.Clone(s.Histograms),
			})
		}
		out = append(out, c)
	}
	return out
}

func TestMatrixMerge_MatchesReference(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	for i := 0; i < 5000; i++ {
		in := randomMatrixResponses(rnd, i%2 == 0)
		want := matrixMergeReference(cloneResponses(in))

		inputs := cloneResponses(in)
		got := matrixMerge(inputs)
		require.Equal(t, want, got, "iteration %d", i)

		// matrixMerge must not modify the inputs' samples, which may be shared with other users
		// (e.g. cached responses).
		require.Equal(t, in, inputs, "iteration %d: inputs were modified", i)
	}
}

func floatStream(name string, timestamps ...int64) SampleStream {
	st := SampleStream{Labels: []mimirpb.LabelAdapter{{Name: "__name__", Value: name}}}
	for _, ts := range timestamps {
		st.Samples = append(st.Samples, mimirpb.FloatSample{TimestampMs: ts, Value: float64(ts)})
	}
	return st
}

func histogramStream(name string, timestamps ...int64) SampleStream {
	st := SampleStream{Labels: []mimirpb.LabelAdapter{{Name: "__name__", Value: name}}}
	for _, ts := range timestamps {
		fh := histogram.FloatHistogram{Count: float64(ts), Sum: float64(ts)}
		st.Histograms = append(st.Histograms, mimirpb.FloatHistogramPair{TimestampMs: ts, Histogram: mimirpb.FloatHistogramFromPrometheusModel(&fh)})
	}
	return st
}

func matrixResponse(series ...SampleStream) *PrometheusResponse {
	return &PrometheusResponse{Status: statusSuccess, Data: &PrometheusData{ResultType: "matrix", Result: series}}
}

func TestMatrixMerge_EdgeCases(t *testing.T) {
	tests := map[string]struct {
		input    []*PrometheusResponse
		expected []SampleStream
	}{
		"no responses": {
			input:    nil,
			expected: []SampleStream{},
		},
		"only responses without data": {
			input:    []*PrometheusResponse{{Status: statusSuccess}, {Status: statusSuccess}},
			expected: []SampleStream{},
		},
		"single response without series": {
			input:    []*PrometheusResponse{matrixResponse()},
			expected: []SampleStream{},
		},
		"responses without data are skipped before a single response with data": {
			input:    []*PrometheusResponse{{Status: statusSuccess}, matrixResponse(floatStream("a", 1, 2), floatStream("b", 1, 2))},
			expected: []SampleStream{floatStream("a", 1, 2), floatStream("b", 1, 2)},
		},
		"responses without data are skipped between responses with data": {
			input:    []*PrometheusResponse{matrixResponse(floatStream("a", 1, 2)), {Status: statusSuccess}, matrixResponse(floatStream("a", 2, 3))},
			expected: []SampleStream{floatStream("a", 1, 2, 3)},
		},
		"single unsorted response is sorted": {
			input:    []*PrometheusResponse{matrixResponse(floatStream("b", 1), floatStream("a", 1))},
			expected: []SampleStream{floatStream("a", 1), floatStream("b", 1)},
		},
		"single response with duplicate series is merged": {
			input:    []*PrometheusResponse{matrixResponse(floatStream("a", 1, 2), floatStream("a", 2, 3))},
			expected: []SampleStream{floatStream("a", 1, 2, 3)},
		},
		"float overlap of one sample is dropped": {
			input:    []*PrometheusResponse{matrixResponse(floatStream("a", 1, 2, 3)), matrixResponse(floatStream("a", 3, 4, 5))},
			expected: []SampleStream{floatStream("a", 1, 2, 3, 4, 5)},
		},
		"float overlap of many samples is dropped": {
			input:    []*PrometheusResponse{matrixResponse(floatStream("a", 1, 2, 3, 4)), matrixResponse(floatStream("a", 2, 3, 4, 5))},
			expected: []SampleStream{floatStream("a", 1, 2, 3, 4, 5)},
		},
		"histogram overlap of one sample is dropped": {
			input:    []*PrometheusResponse{matrixResponse(histogramStream("a", 1, 2, 3)), matrixResponse(histogramStream("a", 3, 4))},
			expected: []SampleStream{histogramStream("a", 1, 2, 3, 4)},
		},
		"histogram overlap of many samples is dropped": {
			input:    []*PrometheusResponse{matrixResponse(histogramStream("a", 1, 2, 3, 4)), matrixResponse(histogramStream("a", 2, 3, 4, 5, 6))},
			expected: []SampleStream{histogramStream("a", 1, 2, 3, 4, 5, 6)},
		},
		"histogram fully covered by the previous response is dropped": {
			input:    []*PrometheusResponse{matrixResponse(histogramStream("a", 1, 2, 3, 4)), matrixResponse(histogramStream("a", 1, 2))},
			expected: []SampleStream{histogramStream("a", 1, 2, 3, 4)},
		},
		"series present in only some responses": {
			input: []*PrometheusResponse{
				matrixResponse(floatStream("a", 1, 2), floatStream("b", 1, 2)),
				matrixResponse(floatStream("b", 3, 4), floatStream("c", 3, 4)),
				matrixResponse(floatStream("a", 5, 6), floatStream("c", 5, 6)),
			},
			expected: []SampleStream{floatStream("a", 1, 2, 5, 6), floatStream("b", 1, 2, 3, 4), floatStream("c", 3, 4, 5, 6)},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			// Whatever the expected output, it must match the previous implementation.
			require.Equal(t, matrixMergeReference(cloneResponsesAllowNilData(tc.input)), matrixMerge(cloneResponsesAllowNilData(tc.input)))
			require.Equal(t, tc.expected, matrixMerge(cloneResponsesAllowNilData(tc.input)))
		})
	}
}

func cloneResponsesAllowNilData(in []*PrometheusResponse) []*PrometheusResponse {
	out := make([]*PrometheusResponse, 0, len(in))
	for _, r := range in {
		if r.Data == nil {
			out = append(out, &PrometheusResponse{Status: r.Status})
			continue
		}
		out = append(out, cloneResponses([]*PrometheusResponse{r})...)
	}
	return out
}

// The merged response may share sample memory with its inputs, so this test documents and enforces the
// contract that makes that safe: the inputs are only released when the merged response is closed, and
// the merged samples are valid until then.
func TestCodec_MergeResponse_MergedSamplesValidUntilClosed(t *testing.T) {
	// poison simulates an input releasing (and a pool reusing) its sample memory on Close.
	poison := func(r *PrometheusResponse) {
		for _, s := range r.Data.Result {
			for i := range s.Samples {
				s.Samples[i] = mimirpb.FloatSample{TimestampMs: -1, Value: -1}
			}
		}
	}

	tests := map[string][]*PrometheusResponse{
		"single response (fast path)": {matrixResponse(floatStream("a", 1, 2, 3), floatStream("b", 1, 2, 3))},
		"split responses (merge)": {
			matrixResponse(floatStream("a", 1, 2, 3), floatStream("b", 1, 2, 3)),
			matrixResponse(floatStream("a", 3, 4, 5), floatStream("c", 3, 4, 5)),
		},
	}

	for name, in := range tests {
		t.Run(name, func(t *testing.T) {
			expected := matrixMergeReference(cloneResponses(in))

			closed := make([]int, len(in))
			responses := make([]Response, 0, len(in))
			for i, r := range in {
				responses = append(responses, &PrometheusResponseWithFinalizer{
					PrometheusResponse: r,
					finalizer:          func() { closed[i]++; poison(r) },
				})
			}

			merged, err := Codec{}.MergeResponse(responses...)
			require.NoError(t, err)

			// Nothing is released by merging.
			require.Equal(t, make([]int, len(in)), closed)
			pr, ok := merged.GetPrometheusResponse()
			require.True(t, ok)
			require.Equal(t, expected, pr.Data.Result)

			// Closing the merged response closes every input exactly once.
			merged.Close()
			for i := range closed {
				require.Equal(t, 1, closed[i], "input %d", i)
			}
		})
	}
}
