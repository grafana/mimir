// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/cortexpb/compat_test.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package mimirpb

import (
	"testing"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"google.golang.org/grpc/mem"

	"github.com/grafana/mimir/pkg/util/test"
)

func TestWriteRequest_MinTimestamp(t *testing.T) {
	req := &WriteRequest{
		Timeseries: []PreallocTimeseries{{TimeSeries: &TimeSeries{
			Samples:    []Sample{{TimestampMs: 10}},
			Exemplars:  []Exemplar{{TimestampMs: 20}},
			Histograms: []Histogram{{Timestamp: 30}},
		}}},
	}
	assert.Equal(t, int64(10), req.MinTimestamp())

	req = &WriteRequest{
		Timeseries: []PreallocTimeseries{{TimeSeries: &TimeSeries{
			Samples:    []Sample{{TimestampMs: 20}},
			Exemplars:  []Exemplar{{TimestampMs: 10}},
			Histograms: []Histogram{{Timestamp: 30}},
		}}},
	}
	assert.Equal(t, int64(10), req.MinTimestamp())

	req = &WriteRequest{
		Timeseries: []PreallocTimeseries{{TimeSeries: &TimeSeries{
			Samples:    []Sample{{TimestampMs: 20}},
			Exemplars:  []Exemplar{{TimestampMs: 30}},
			Histograms: []Histogram{{Timestamp: 10}},
		}}},
	}
	assert.Equal(t, int64(10), req.MinTimestamp())
}

func TestWriteRequest_IsEmpty(t *testing.T) {
	t.Run("should return false if a WriteRequest has both Timeseries and Metadata", func(t *testing.T) {
		req := &WriteRequest{
			Timeseries: []PreallocTimeseries{{TimeSeries: &TimeSeries{
				Samples: []Sample{{TimestampMs: 20}},
			}}},
			Metadata: []*MetricMetadata{
				{Type: COUNTER, MetricFamilyName: "test_metric", Help: "This is a test metric."},
			},
		}

		assert.False(t, req.IsEmpty())
	})

	t.Run("should return false if a WriteRequest has only Timeseries", func(t *testing.T) {
		req := &WriteRequest{
			Timeseries: []PreallocTimeseries{{TimeSeries: &TimeSeries{
				Samples: []Sample{{TimestampMs: 20}},
			}}},
		}

		assert.False(t, req.IsEmpty())
	})

	t.Run("should return false if a WriteRequest has only Metadata", func(t *testing.T) {
		req := &WriteRequest{
			Metadata: []*MetricMetadata{
				{Type: COUNTER, MetricFamilyName: "test_metric", Help: "This is a test metric."},
			},
		}

		assert.False(t, req.IsEmpty())
	})

	t.Run("should return true if a WriteRequest has no Timeseries and Metadata", func(t *testing.T) {
		req := &WriteRequest{
			Source:              API,
			SkipLabelValidation: true,
		}

		assert.True(t, req.IsEmpty())
	})
}

func TestWriteRequest_FieldSize(t *testing.T) {
	req := &WriteRequest{
		Timeseries: []PreallocTimeseries{{TimeSeries: &TimeSeries{
			Samples:    []Sample{{TimestampMs: 20}},
			Exemplars:  []Exemplar{{TimestampMs: 30}},
			Histograms: []Histogram{{Timestamp: 10}},
		}}},
		Metadata: []*MetricMetadata{
			{Type: COUNTER, MetricFamilyName: "test_metric", Help: "This is a test metric."},
		},
	}

	t.Run("MetadataSize and TimeseriesSize", func(t *testing.T) {
		origSize := req.Size()
		metadataSize := req.MetadataSize()
		timeseriesSize := req.TimeseriesSize()

		assert.Less(t, metadataSize, origSize)
		assert.Less(t, timeseriesSize, origSize)
		assert.Equal(t, metadataSize+timeseriesSize, req.Size())

		reqWithoutTimeseries := *req
		reqWithoutTimeseries.Timeseries = nil
		assert.Equal(t, origSize-timeseriesSize, reqWithoutTimeseries.Size())

		reqWithoutMetadata := *req
		reqWithoutMetadata.Metadata = nil
		assert.Equal(t, origSize-metadataSize, reqWithoutMetadata.Size())
	})

	reqv2 := &WriteRequest{
		SymbolsRW2: []string{"", "1", "2", "3", "4"},
		TimeseriesRW2: []TimeSeriesRW2{{
			LabelsRefs: []uint32{1, 2, 3, 4},
			Samples:    []Sample{{TimestampMs: 20}},
			Exemplars:  []ExemplarRW2{{Timestamp: 30}},
			Histograms: []Histogram{{Timestamp: 10}},
		}},
	}

	t.Run("TimeseriesRW2Size and SymbolsRW2Size", func(t *testing.T) {
		origSize := reqv2.Size()
		timeseriesSize := reqv2.TimeseriesRW2Size()
		symbolsSize := reqv2.SymbolsRW2Size()
		assert.Less(t, timeseriesSize, origSize)
		assert.Less(t, symbolsSize, origSize)
		assert.Equal(t, timeseriesSize+symbolsSize, reqv2.Size())

		reqWithoutTimeseries := *reqv2
		reqWithoutTimeseries.TimeseriesRW2 = nil
		assert.Equal(t, origSize-timeseriesSize, reqWithoutTimeseries.Size())

		reqWithoutSymbols := *reqv2
		reqWithoutSymbols.SymbolsRW2 = nil
		assert.Equal(t, origSize-symbolsSize, reqWithoutSymbols.Size())
	})
}

func TestIsFloatHistogram(t *testing.T) {
	tests := map[string]struct {
		histogram Histogram
		expected  bool
	}{
		"empty int histogram": {
			histogram: FromHistogramToHistogramProto(0, &histogram.Histogram{
				Sum:           0,
				Count:         0,
				ZeroThreshold: 0.001,
				Schema:        2,
				PositiveSpans: []histogram.Span{
					{Offset: 0, Length: 1},
					{Offset: 3, Length: 1},
					{Offset: 2, Length: 2},
				},
				PositiveBuckets: []int64{0, 0, 0, 0},
			}),
			expected: false,
		},
		"empty float histogram": {
			histogram: FromFloatHistogramToHistogramProto(0, &histogram.FloatHistogram{
				Sum:           0,
				Count:         0,
				ZeroThreshold: 0.001,
				Schema:        2,
				PositiveSpans: []histogram.Span{
					{Offset: 0, Length: 1},
					{Offset: 3, Length: 1},
					{Offset: 2, Length: 2},
				},
				PositiveBuckets: []float64{0, 0, 0, 0},
			}),
			expected: true,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			res := testData.histogram.IsFloatHistogram()
			require.Equal(t, testData.expected, res)
		})
	}
}

func TestCodecV2_Unmarshal(t *testing.T) {
	c := codecV2{}

	var origReq WriteRequest
	data, err := c.Marshal(&origReq)
	require.NoError(t, err)

	var req WriteRequest
	require.NoError(t, c.Unmarshal(data, &req))

	require.True(t, origReq.Equal(req))

	require.NotNil(t, req.Buffer())
	req.FreeBuffer()
}

func TestHistogram_BucketsCount(t *testing.T) {
	tests := []struct {
		name      string
		histogram Histogram
		expected  int
	}{
		{
			name:      "empty histogram",
			histogram: Histogram{},
			expected:  0,
		},
		{
			name:      "int histogram",
			histogram: FromHistogramToHistogramProto(0, test.GenerateTestHistogram(0)),
			expected:  8,
		},
		{
			name:      "float histogram",
			histogram: FromFloatHistogramToHistogramProto(0, test.GenerateTestFloatHistogram(0)),
			expected:  8,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, tt.histogram.BucketCount())
		})
	}
}

func TestBufferHolder_FreeBuffer_Idempotent(t *testing.T) {
	// Create a buffer via unmarshalling
	c := codecV2{}
	var origReq WriteRequest
	data, err := c.Marshal(&origReq)
	require.NoError(t, err)

	var req WriteRequest
	require.NoError(t, c.Unmarshal(data, &req))
	require.NotNil(t, req.Buffer())

	// First FreeBuffer should work
	req.FreeBuffer()

	// Second FreeBuffer should be a no-op (buffer is now nil), not panic
	assert.NotPanics(t, func() {
		req.FreeBuffer()
	})

	// Buffer should be nil after FreeBuffer
	assert.Nil(t, req.Buffer())
}

func TestAddSourceBufferHolder_DeduplicationByBuffer(t *testing.T) {
	// Create a buffer via unmarshalling
	c := codecV2{}
	var origReq WriteRequest
	data, err := c.Marshal(&origReq)
	require.NoError(t, err)

	var sourceReq WriteRequest
	require.NoError(t, c.Unmarshal(data, &sourceReq))
	require.NotNil(t, sourceReq.Buffer())

	buf := sourceReq.Buffer()

	// Create a destination WriteRequest
	var destReq WriteRequest

	// Add the source buffer holder
	destReq.AddSourceBufferHolder(&sourceReq.BufferHolder)

	// Create a second BufferHolder pointing to the same buffer
	secondHolder := BufferHolder{buffer: buf}

	// Adding the same buffer via a different BufferHolder should not add a duplicate ref
	destReq.AddSourceBufferHolder(&secondHolder)

	// There should only be one entry in the map (keyed by buffer, not by BufferHolder pointer)
	assert.Len(t, destReq.sourceBufferHolders, 1)

	// Clean up
	destReq.FreeBuffer()
	sourceReq.FreeBuffer()
}

func TestWriteRequest_FreeBuffer_WithSourceHolders_Idempotent(t *testing.T) {
	// Create a buffer via unmarshalling
	var c codecV2
	var origReq WriteRequest
	data, err := c.Marshal(&origReq)
	require.NoError(t, err)
	var sourceReq WriteRequest
	require.NoError(t, c.Unmarshal(data, &sourceReq))
	t.Cleanup(sourceReq.FreeBuffer)
	require.NotNil(t, sourceReq.Buffer())

	// Create a destination WriteRequest and add source buffer holder.
	var destReq WriteRequest
	destReq.AddSourceBufferHolder(&sourceReq.BufferHolder)
	require.Len(t, destReq.sourceBufferHolders, 1)

	// First FreeBuffer should work.
	destReq.FreeBuffer()

	// Second FreeBuffer should be a no-op.
	assert.NotPanics(t, func() {
		destReq.FreeBuffer()
	})
	// sourceBufferHolders should be nil after FreeBuffer.
	assert.Nil(t, destReq.sourceBufferHolders)
}

func TestAddSourceBufferHolder_AfterFreeBuffer(t *testing.T) {
	// Create a buffer via unmarshalling
	c := codecV2{}
	var origReq WriteRequest
	data, err := c.Marshal(&origReq)
	require.NoError(t, err)

	var sourceReq WriteRequest
	require.NoError(t, c.Unmarshal(data, &sourceReq))
	require.NotNil(t, sourceReq.Buffer())

	// Free the source buffer first
	sourceReq.FreeBuffer()
	assert.Nil(t, sourceReq.Buffer())

	// Create a destination WriteRequest
	var destReq WriteRequest

	// Adding a BufferHolder with nil buffer should be a no-op
	destReq.AddSourceBufferHolder(&sourceReq.BufferHolder)

	// The sourceBufferHolders map should remain nil (not initialized)
	assert.Nil(t, destReq.sourceBufferHolders)
}

func TestCodecV2_SelfMarshalingMessages(t *testing.T) {
	// The OTLP pdata messages encode and decode themselves. They aren't gogo or protobuf-go messages, so the codec
	// must handle them directly instead of panicking.
	req := pmetricotlp.NewExportRequest()
	metric := req.Metrics().ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	metric.SetName("foo")
	metric.SetEmptyGauge().DataPoints().AppendEmpty().SetDoubleValue(1)

	data, err := globalCodec.Marshal(req)
	require.NoError(t, err)
	defer data.Free()

	decoded := pmetricotlp.NewExportRequest()
	require.NoError(t, globalCodec.Unmarshal(data, &decoded))
	require.Equal(t, 1, decoded.Metrics().ResourceMetrics().Len())
	require.Equal(t, "foo", decoded.Metrics().ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).Name())

	// A payload split over several buffers decodes too, and its metric name doesn't alias the released buffers.
	raw := data.Materialize()
	half := len(raw) / 2
	first, second := append([]byte(nil), raw[:half]...), append([]byte(nil), raw[half:]...)
	split := mem.BufferSlice{mem.SliceBuffer(first), mem.SliceBuffer(second)}
	decoded = pmetricotlp.NewExportRequest()
	require.NoError(t, globalCodec.Unmarshal(split, &decoded))
	for i := range first {
		first[i] = 'x'
	}
	for i := range second {
		second[i] = 'x'
	}
	require.Equal(t, "foo", decoded.Metrics().ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).Name())

	// Responses are encoded too.
	respData, err := globalCodec.Marshal(pmetricotlp.NewExportResponse())
	require.NoError(t, err)
	respData.Free()
}
