// SPDX-License-Identifier: AGPL-3.0-only

package mimirpb

import (
	"reflect"
	"strings"
	"testing"

	rw2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"
	"github.com/stretchr/testify/require"
	"github.com/xlab/treeprint"

	"github.com/grafana/mimir/pkg/util/rw2util"
	"github.com/grafana/mimir/pkg/util/test"
)

// Tests related to Prometheus Remote Write v2 (RW2) compatibility.

func TestRW2TypesCompatible(t *testing.T) {
	expectedType := reflect.TypeOf(rw2.Request{})
	actualType := reflect.TypeOf(WriteRequestRW2{})

	expectedTree := treeprint.NewWithRoot("<root>")
	// We ignore the XXX_ fields because RW2 in Prometheus has them,
	// but we don't. Which also means that the offsets would be different.
	// But we are not going to cast between the two types, so offsets
	// don't matter.
	test.AddTypeToTree(expectedType, expectedTree, false, true, true, false)

	actualTree := treeprint.NewWithRoot("<root>")
	test.AddTypeToTree(actualType, actualTree, false, true, true, false)

	// mimirpb.Sample retains its historical timestamp-before-value field order.
	// Swap those fields and normalize TimestampMs to the upstream Timestamp name
	// when comparing the protobuf shapes.
	var firstValue, secondValue string
	rootNode, _ := actualTree.(*treeprint.Node)
	firstValue, _ = rootNode.Nodes[1].Nodes[1].Nodes[0].Value.(string)
	secondValue, _ = rootNode.Nodes[1].Nodes[1].Nodes[1].Value.(string)
	rootNode.Nodes[1].Nodes[1].Nodes[0].Value = secondValue
	rootNode.Nodes[1].Nodes[1].Nodes[1].Value = strings.ReplaceAll(firstValue, "TimestampMs", "Timestamp")

	// Mimir's RW2 types match upstream Prometheus, except we retain the series-level CreatedTimestamp.
	// See mimir.proto for more details.
	rootNode, _ = expectedTree.(*treeprint.Node)
	rootNode.Nodes[1].AddNode("+0 CreatedTimestamp: int64 protobuf:varint,6")

	require.Equal(t, expectedTree.String(), actualTree.String(), "Proto types are not compatible")
}

func TestRW2Unmarshal(t *testing.T) {
	t.Run("rw2 compatible produces expected WriteRequest", func(t *testing.T) {
		syms := rw2util.NewSymbolTableBuilder(nil)
		// Create a new WriteRequest with some sample data.
		writeRequest := makeTestRW2WriteRequest(syms)
		data, err := writeRequest.Marshal()
		require.NoError(t, err)

		// Unmarshal the data back into Mimir's WriteRequest.
		received := PreallocWriteRequest{}
		received.UnmarshalFromRW2 = true
		err = received.Unmarshal(data)
		require.NoError(t, err)

		expected := &PreallocWriteRequest{
			WriteRequest: WriteRequest{
				Timeseries: []PreallocTimeseries{
					{
						TimeSeries: &TimeSeries{
							Labels: []LabelAdapter{
								{
									Name:  "__name__",
									Value: "test_metric_total",
								},
								{
									Name:  "job",
									Value: "test_job",
								},
							},
							Samples: []Sample{
								{
									Value:       123.456,
									TimestampMs: 1234567890,
								},
							},
							Exemplars: []Exemplar{
								{
									Value:       123.456,
									TimestampMs: 1234567890,
									Labels: []LabelAdapter{
										{
											Name:  "__name__",
											Value: "test_metric_total",
										},
										{
											Name:  "traceID",
											Value: "1234567890abcdef",
										},
									},
								},
							},
						},
					},
				},
				Metadata: []*MetricMetadata{
					{
						MetricFamilyName: "test_metric_total",
						Type:             COUNTER,
						Help:             "test_metric_help",
						Unit:             "test_metric_unit",
					},
				},
				unmarshalFromRW2: true,
			},
			UnmarshalFromRW2: true,
		}

		// Check that the unmarshalled data matches the original data.
		require.Equal(t, expected, &received)
	})

	t.Run("zero timeseries does not panic", func(t *testing.T) {
		syms := rw2util.NewSymbolTableBuilder(nil)
		syms.GetSymbol("unused_symbol")
		req := &WriteRequest{
			SymbolsRW2: syms.GetSymbols(),
		}

		data, err := req.Marshal()
		require.NoError(t, err)

		received := PreallocWriteRequest{
			UnmarshalFromRW2: true,
		}
		require.NoError(t, received.Unmarshal(data))
		require.Empty(t, received.Timeseries)
		require.Empty(t, received.Metadata)
	})

	t.Run("metadata for all metric types map to expected values", func(t *testing.T) {
		tc := []struct {
			name    string
			rw2Type MetadataRW2_MetricType
			rw1Type MetricMetadata_MetricType
		}{
			{"UNKNOWN", METRIC_TYPE_UNSPECIFIED, UNKNOWN},
			{"COUNTER", METRIC_TYPE_COUNTER, COUNTER},
			{"GAUGE", METRIC_TYPE_GAUGE, GAUGE},
			{"HISTOGRAM", METRIC_TYPE_HISTOGRAM, HISTOGRAM},
			{"GAUGEHISTOGRAM", METRIC_TYPE_GAUGEHISTOGRAM, GAUGEHISTOGRAM},
			{"SUMMARY", METRIC_TYPE_SUMMARY, SUMMARY},
			{"INFO", METRIC_TYPE_INFO, INFO},
			{"STATESET", METRIC_TYPE_STATESET, STATESET},
		}

		for _, tt := range tc {
			t.Run(tt.name, func(t *testing.T) {
				syms := rw2util.NewSymbolTableBuilder(nil)
				writeRequest := &WriteRequest{
					TimeseriesRW2: []TimeSeriesRW2{
						{
							LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_total")},
							Metadata: MetadataRW2{
								Type:    tt.rw2Type,
								HelpRef: syms.GetSymbol("test_metric_help"),
								UnitRef: syms.GetSymbol("test_metric_unit"),
							},
						},
					},
				}
				writeRequest.SymbolsRW2 = syms.GetSymbols()
				data, err := writeRequest.Marshal()
				require.NoError(t, err)

				// Unmarshal the data back into Mimir's WriteRequest.
				received := PreallocWriteRequest{}
				received.UnmarshalFromRW2 = true
				err = received.Unmarshal(data)
				require.NoError(t, err)

				expected := &PreallocWriteRequest{
					WriteRequest: WriteRequest{
						Timeseries: []PreallocTimeseries{
							{
								TimeSeries: &TimeSeries{
									Labels: []LabelAdapter{
										{
											Name:  "__name__",
											Value: "test_metric_total",
										},
									},
									Samples:   []Sample{},
									Exemplars: []Exemplar{},
								},
							},
						},
						Metadata: []*MetricMetadata{
							{
								MetricFamilyName: "test_metric_total",
								Type:             tt.rw1Type,
								Help:             "test_metric_help",
								Unit:             "test_metric_unit",
							},
						},
						unmarshalFromRW2: true,
					},
					UnmarshalFromRW2: true,
				}
				// Check that the unmarshalled data matches the original data.
				require.Equal(t, expected, &received)
			})
		}
	})

	t.Run("metadata metric family name is normalized based on type", func(t *testing.T) {
		syms := rw2util.NewSymbolTableBuilder(nil)
		writeRequest := &WriteRequest{
			TimeseriesRW2: []TimeSeriesRW2{
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_summary_count")},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_SUMMARY,
						HelpRef: syms.GetSymbol("test_metric_help"),
						UnitRef: syms.GetSymbol("test_metric_unit"),
					},
				},
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_summary_sum")},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_SUMMARY,
						HelpRef: syms.GetSymbol("test_metric_help"),
						UnitRef: syms.GetSymbol("test_metric_unit"),
					},
				},
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_histogram_bucket")},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_HISTOGRAM,
						HelpRef: syms.GetSymbol("test_metric_help"),
						UnitRef: syms.GetSymbol("test_metric_unit"),
					},
				},
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_histogram_count")},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_HISTOGRAM,
						HelpRef: syms.GetSymbol("test_metric_help"),
						UnitRef: syms.GetSymbol("test_metric_unit"),
					},
				},
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_histogram_sum")},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_HISTOGRAM,
						HelpRef: syms.GetSymbol("test_metric_help"),
						UnitRef: syms.GetSymbol("test_metric_unit"),
					},
				},
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_gaugehistogram_bucket")},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_GAUGEHISTOGRAM,
						HelpRef: syms.GetSymbol("test_metric_help"),
						UnitRef: syms.GetSymbol("test_metric_unit"),
					},
				},
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_gaugehistogram_gcount")},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_GAUGEHISTOGRAM,
						HelpRef: syms.GetSymbol("test_metric_help"),
						UnitRef: syms.GetSymbol("test_metric_unit"),
					},
				},
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_gaugehistogram_gsum")},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_GAUGEHISTOGRAM,
						HelpRef: syms.GetSymbol("test_metric_help"),
						UnitRef: syms.GetSymbol("test_metric_unit"),
					},
				},
			},
		}
		writeRequest.SymbolsRW2 = syms.GetSymbols()
		data, err := writeRequest.Marshal()
		require.NoError(t, err)

		// Unmarshal the data back into Mimir's WriteRequest.
		received := PreallocWriteRequest{}
		received.UnmarshalFromRW2 = true
		err = received.Unmarshal(data)
		require.NoError(t, err)

		// 8 metadata carrier series
		require.Len(t, received.Timeseries, 8)
		expMetadata := []*MetricMetadata{
			{
				Type:             SUMMARY,
				MetricFamilyName: "test_metric_summary",
				Help:             "test_metric_help",
				Unit:             "test_metric_unit",
			},
			{
				Type:             HISTOGRAM,
				MetricFamilyName: "test_metric_histogram",
				Help:             "test_metric_help",
				Unit:             "test_metric_unit",
			},
			{
				Type:             GAUGEHISTOGRAM,
				MetricFamilyName: "test_metric_gaugehistogram",
				Help:             "test_metric_help",
				Unit:             "test_metric_unit",
			},
		}
		require.Equal(t, expMetadata, received.Metadata)
	})

	t.Run("metadata metric family name is not normalized if SkipNormalizeMetricName is set", func(t *testing.T) {
		syms := rw2util.NewSymbolTableBuilder(nil)
		writeRequest := &WriteRequest{
			TimeseriesRW2: []TimeSeriesRW2{
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_summary_count")},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_SUMMARY,
						HelpRef: syms.GetSymbol("test_metric_help"),
						UnitRef: syms.GetSymbol("test_metric_unit"),
					},
				},
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_summary_sum")},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_SUMMARY,
						HelpRef: syms.GetSymbol("test_metric_help"),
						UnitRef: syms.GetSymbol("test_metric_unit"),
					},
				},
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_histogram_bucket")},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_HISTOGRAM,
						HelpRef: syms.GetSymbol("test_metric_help"),
						UnitRef: syms.GetSymbol("test_metric_unit"),
					},
				},
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_histogram_count")},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_HISTOGRAM,
						HelpRef: syms.GetSymbol("test_metric_help"),
						UnitRef: syms.GetSymbol("test_metric_unit"),
					},
				},
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_histogram_sum")},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_HISTOGRAM,
						HelpRef: syms.GetSymbol("test_metric_help"),
						UnitRef: syms.GetSymbol("test_metric_unit"),
					},
				},
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_gaugehistogram_bucket")},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_GAUGEHISTOGRAM,
						HelpRef: syms.GetSymbol("test_metric_help"),
						UnitRef: syms.GetSymbol("test_metric_unit"),
					},
				},
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_gaugehistogram_gcount")},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_GAUGEHISTOGRAM,
						HelpRef: syms.GetSymbol("test_metric_help"),
						UnitRef: syms.GetSymbol("test_metric_unit"),
					},
				},
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_gaugehistogram_gsum")},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_GAUGEHISTOGRAM,
						HelpRef: syms.GetSymbol("test_metric_help"),
						UnitRef: syms.GetSymbol("test_metric_unit"),
					},
				},
			},
		}
		writeRequest.SymbolsRW2 = syms.GetSymbols()
		data, err := writeRequest.Marshal()
		require.NoError(t, err)

		// Unmarshal the data back into Mimir's WriteRequest.
		received := PreallocWriteRequest{
			SkipNormalizeMetadataMetricName: true,
		}
		received.UnmarshalFromRW2 = true
		err = received.Unmarshal(data)
		require.NoError(t, err)

		// 8 metadata carrier series
		require.Len(t, received.Timeseries, 8)
		expMetadata := []*MetricMetadata{
			{
				Type:             SUMMARY,
				MetricFamilyName: "test_metric_summary_count",
				Help:             "test_metric_help",
				Unit:             "test_metric_unit",
			},
			{
				Type:             SUMMARY,
				MetricFamilyName: "test_metric_summary_sum",
				Help:             "test_metric_help",
				Unit:             "test_metric_unit",
			},
			{
				Type:             HISTOGRAM,
				MetricFamilyName: "test_metric_histogram_bucket",
				Help:             "test_metric_help",
				Unit:             "test_metric_unit",
			},
			{
				Type:             HISTOGRAM,
				MetricFamilyName: "test_metric_histogram_count",
				Help:             "test_metric_help",
				Unit:             "test_metric_unit",
			},
			{
				Type:             HISTOGRAM,
				MetricFamilyName: "test_metric_histogram_sum",
				Help:             "test_metric_help",
				Unit:             "test_metric_unit",
			},
			{
				Type:             GAUGEHISTOGRAM,
				MetricFamilyName: "test_metric_gaugehistogram_bucket",
				Help:             "test_metric_help",
				Unit:             "test_metric_unit",
			},
			{
				Type:             GAUGEHISTOGRAM,
				MetricFamilyName: "test_metric_gaugehistogram_gcount",
				Help:             "test_metric_help",
				Unit:             "test_metric_unit",
			},
			{
				Type:             GAUGEHISTOGRAM,
				MetricFamilyName: "test_metric_gaugehistogram_gsum",
				Help:             "test_metric_help",
				Unit:             "test_metric_unit",
			},
		}
		require.Equal(t, expMetadata, received.Metadata)
	})

	t.Run("rw2 with offset produces expected WriteRequest", func(t *testing.T) {
		syms := rw2util.NewSymbolTableBuilderWithCommon(nil, 256, nil)
		// Create a new WriteRequest with some sample data.
		writeRequest := makeTestRW2WriteRequest(syms)
		data, err := writeRequest.Marshal()
		require.NoError(t, err)

		// Unmarshal the data back into Mimir's WriteRequest.
		received := PreallocWriteRequest{}
		received.UnmarshalFromRW2 = true
		received.RW2SymbolOffset = 256
		err = received.Unmarshal(data)
		require.NoError(t, err)

		expected := &PreallocWriteRequest{
			WriteRequest: WriteRequest{
				Timeseries: []PreallocTimeseries{
					{
						TimeSeries: &TimeSeries{
							Labels: []LabelAdapter{
								{
									Name:  "__name__",
									Value: "test_metric_total",
								},
								{
									Name:  "job",
									Value: "test_job",
								},
							},
							Samples: []Sample{
								{
									Value:       123.456,
									TimestampMs: 1234567890,
								},
							},
							Exemplars: []Exemplar{
								{
									Value:       123.456,
									TimestampMs: 1234567890,
									Labels: []LabelAdapter{
										{
											Name:  "__name__",
											Value: "test_metric_total",
										},
										{
											Name:  "traceID",
											Value: "1234567890abcdef",
										},
									},
								},
							},
						},
					},
				},
				Metadata: []*MetricMetadata{
					{
						MetricFamilyName: "test_metric_total",
						Type:             COUNTER,
						Help:             "test_metric_help",
						Unit:             "test_metric_unit",
					},
				},
				unmarshalFromRW2: true,
				rw2symbols:       rw2PagedSymbols{offset: 256},
			},
			UnmarshalFromRW2: true,
			RW2SymbolOffset:  256,
		}

		// Check that the unmarshalled data matches the original data.
		require.Equal(t, expected, &received)
	})

	t.Run("wrong offset fails to unmarshal", func(t *testing.T) {
		syms := rw2util.NewSymbolTableBuilderWithCommon(nil, 256, nil)
		// Create a new WriteRequest with some sample data.
		writeRequest := makeTestRW2WriteRequest(syms)
		data, err := writeRequest.Marshal()
		require.NoError(t, err)

		// Unmarshal the data back into Mimir's WriteRequest.
		received := PreallocWriteRequest{}
		received.UnmarshalFromRW2 = true
		// If the offset is so high that references become invalid, reject the request.
		received.RW2SymbolOffset = 258
		err = received.Unmarshal(data)
		require.ErrorContains(t, err, "invalid")

		// Unmarshal the data back into Mimir's WriteRequest.
		received = PreallocWriteRequest{}
		received.UnmarshalFromRW2 = true
		// If the offset is so low that references point to the common symbols range, with no common symbols defined,
		// fail the request.
		received.RW2SymbolOffset = 255
		err = received.Unmarshal(data)

		require.ErrorContains(t, err, "invalid")
	})

	t.Run("offset and shared symbols produces expected write request", func(t *testing.T) {
		commonSymbols := []string{"", "__name__", "job"}
		syms := rw2util.NewSymbolTableBuilderWithCommon(nil, uint32(len(commonSymbols)), commonSymbols)
		// Create a new WriteRequest with some sample data.
		writeRequest := makeTestRW2WriteRequest(syms)
		data, err := writeRequest.Marshal()
		require.NoError(t, err)

		// Unmarshal the data back into Mimir's WriteRequest.
		received := PreallocWriteRequest{}
		received.UnmarshalFromRW2 = true
		received.RW2SymbolOffset = uint32(len(commonSymbols))
		received.RW2CommonSymbols = commonSymbols
		err = received.Unmarshal(data)
		require.NoError(t, err)

		expected := &PreallocWriteRequest{
			WriteRequest: WriteRequest{
				Timeseries: []PreallocTimeseries{
					{
						TimeSeries: &TimeSeries{
							Labels: []LabelAdapter{
								{
									Name:  "__name__",
									Value: "test_metric_total",
								},
								{
									Name:  "job",
									Value: "test_job",
								},
							},
							Samples: []Sample{
								{
									Value:       123.456,
									TimestampMs: 1234567890,
								},
							},
							Exemplars: []Exemplar{
								{
									Value:       123.456,
									TimestampMs: 1234567890,
									Labels: []LabelAdapter{
										{
											Name:  "__name__",
											Value: "test_metric_total",
										},
										{
											Name:  "traceID",
											Value: "1234567890abcdef",
										},
									},
								},
							},
						},
					},
				},
				Metadata: []*MetricMetadata{
					{
						MetricFamilyName: "test_metric_total",
						Type:             COUNTER,
						Help:             "test_metric_help",
						Unit:             "test_metric_unit",
					},
				},
				unmarshalFromRW2: true,
				rw2symbols:       rw2PagedSymbols{offset: 3, commonSymbols: commonSymbols},
			},
			UnmarshalFromRW2: true,
			RW2SymbolOffset:  3,
			RW2CommonSymbols: commonSymbols,
		}

		// Check that the unmarshalled data matches the original data.
		require.Equal(t, expected, &received)
	})

	t.Run("common symbol received but none defined", func(t *testing.T) {
		syms := rw2util.NewSymbolTableBuilderWithCommon(nil, 256, nil)
		// Create a new WriteRequest with some sample data.
		writeRequest := makeTestRW2WriteRequest(syms)
		writeRequest.TimeseriesRW2[0].LabelsRefs[0] = 128 // In the reserved space
		data, err := writeRequest.Marshal()
		require.NoError(t, err)

		// Unmarshal the data back into Mimir's WriteRequest.
		received := PreallocWriteRequest{}
		received.UnmarshalFromRW2 = true
		received.RW2SymbolOffset = 256
		received.RW2CommonSymbols = nil
		err = received.Unmarshal(data)
		require.ErrorContains(t, err, "invalid")
	})

	t.Run("zero refs translate to empty string despite offset", func(t *testing.T) {
		syms := rw2util.NewSymbolTableBuilderWithCommon(nil, 256, nil)
		writeRequest := &rw2.Request{
			Timeseries: []rw2.TimeSeries{
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_total"), syms.GetSymbol("job"), syms.GetSymbol("test_job")},
					Samples: []rw2.Sample{
						{
							Value:     123.456,
							Timestamp: 1234567890,
						},
					},
					Exemplars: []rw2.Exemplar{
						{
							Value:      123.456,
							Timestamp:  1234567890,
							LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_total"), syms.GetSymbol("traceID"), syms.GetSymbol("1234567890abcdef")},
						},
					},
					Metadata: rw2.Metadata{
						Type:    rw2.Metadata_METRIC_TYPE_COUNTER,
						HelpRef: syms.GetSymbol("test_metric_help"),
						// UnitRef: left default!
					},
				},
			},
		}
		writeRequest.Symbols = syms.GetSymbols()
		data, err := writeRequest.Marshal()
		require.NoError(t, err)

		received := PreallocWriteRequest{}
		received.UnmarshalFromRW2 = true
		received.RW2SymbolOffset = 256
		err = received.Unmarshal(data)
		require.NoError(t, err)
		require.Equal(t, "", received.Metadata[0].Unit)
	})

	t.Run("common symbol out of bounds", func(t *testing.T) {
		commonSyms := []string{"__name__"}
		syms := rw2util.NewSymbolTableBuilderWithCommon(nil, 256, commonSyms)
		// Create a new WriteRequest with some sample data.
		writeRequest := makeTestRW2WriteRequest(syms)
		writeRequest.TimeseriesRW2[0].LabelsRefs[0] = 1 // Out of bounds common symbol.
		data, err := writeRequest.Marshal()
		require.NoError(t, err)

		// Unmarshal the data back into Mimir's WriteRequest.
		received := PreallocWriteRequest{}
		received.UnmarshalFromRW2 = true
		received.RW2SymbolOffset = 256
		received.RW2CommonSymbols = commonSyms
		err = received.Unmarshal(data)
		require.ErrorContains(t, err, "invalid")
	})

	t.Run("messages where the first symbol is not empty string are rejected", func(t *testing.T) {
		writeRequest := &rw2.Request{
			Symbols: []string{"__name__", "test_metric_total", "job", "my_job"},
			Timeseries: []rw2.TimeSeries{
				{
					LabelsRefs: []uint32{0, 1, 2, 3},
					Samples: []rw2.Sample{
						{
							Value:     123.456,
							Timestamp: 1234567890,
						},
					},
				},
			},
		}
		data, err := writeRequest.Marshal()
		require.NoError(t, err)

		// Unmarshal the data back into Mimir's WriteRequest.
		received := PreallocWriteRequest{}
		received.UnmarshalFromRW2 = true
		err = received.Unmarshal(data)
		require.ErrorContains(t, err, "symbols must start with empty string")
	})

	t.Run("metadata order is deterministic", func(t *testing.T) {
		const numRuns = 1000

		for range numRuns {
			syms := rw2util.NewSymbolTableBuilder(nil)
			// Create a new WriteRequest with some sample data.
			writeRequest := makeTestRW2WriteRequest(syms)
			writeRequest.TimeseriesRW2 = []TimeSeriesRW2{
				// Keep the one we already built
				writeRequest.TimeseriesRW2[0],
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("metric_2")},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_COUNTER,
						HelpRef: syms.GetSymbol("metric_2 help text."),
					},
				},
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("metric_3")},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_COUNTER,
						HelpRef: syms.GetSymbol("metric_3 help text."),
					},
				},
				// Duplicate, should be filtered out.
				{
					LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("metric_2")},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_COUNTER,
						HelpRef: syms.GetSymbol("duplicated metric_2 help text, but different."),
					},
				},
			}
			writeRequest.SymbolsRW2 = syms.GetSymbols()
			data, err := writeRequest.Marshal()
			require.NoError(t, err)

			// Unmarshal the data back into Mimir's WriteRequest.
			received := PreallocWriteRequest{}
			received.UnmarshalFromRW2 = true
			err = received.Unmarshal(data)
			require.NoError(t, err)

			require.Len(t, received.Metadata, 3)
			require.Equal(t, "test_metric_total", received.Metadata[0].MetricFamilyName)
			require.Equal(t, "metric_2", received.Metadata[1].MetricFamilyName)
			require.Equal(t, "metric_3", received.Metadata[2].MetricFamilyName)

			require.Equal(t, "metric_2 help text.", received.Metadata[1].Help)
		}
	})

	t.Run("conflicting metadata, first metadata wins by default", func(t *testing.T) {
		writeRequest := &WriteRequest{
			SymbolsRW2: []string{"", "__name__", "my_cool_series", "It's a cool series, but old description.", "It's a cool series, but new description.", "megawatts"},
			TimeseriesRW2: []TimeSeriesRW2{
				{
					LabelsRefs: []uint32{1, 2},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_COUNTER,
						HelpRef: 3,
						UnitRef: 5,
					},
				},
				{
					LabelsRefs: []uint32{1, 2},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_COUNTER,
						HelpRef: 4,
						UnitRef: 5,
					},
				},
			},
		}
		data, err := writeRequest.Marshal()
		require.NoError(t, err)

		// Unmarshal the data back into Mimir's WriteRequest.
		received := PreallocWriteRequest{}
		received.UnmarshalFromRW2 = true
		err = received.Unmarshal(data)
		require.NoError(t, err)

		require.Len(t, received.Metadata, 1)
		require.Equal(t, received.Metadata[0].MetricFamilyName, "my_cool_series")
		require.Equal(t, received.Metadata[0].Type, COUNTER)
		require.Equal(t, received.Metadata[0].Help, "It's a cool series, but old description.")
		require.Equal(t, received.Metadata[0].Unit, "megawatts")
	})

	t.Run("conflicting metadata, skipDeduplicateMetadata is true, both metadata and their order is preserved", func(t *testing.T) {
		writeRequest := &WriteRequest{
			SymbolsRW2: []string{"", "__name__", "my_cool_series", "It's a cool series, but old description.", "It's a cool series, but new description.", "megawatts"},
			TimeseriesRW2: []TimeSeriesRW2{
				{
					LabelsRefs: []uint32{1, 2},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_COUNTER,
						HelpRef: 3,
						UnitRef: 5,
					},
				},
				{
					LabelsRefs: []uint32{1, 2},
					Metadata: MetadataRW2{
						Type:    METRIC_TYPE_COUNTER,
						HelpRef: 4,
						UnitRef: 5,
					},
				},
			},
		}
		data, err := writeRequest.Marshal()
		require.NoError(t, err)

		// Unmarshal the data back into Mimir's WriteRequest.
		received := PreallocWriteRequest{
			SkipDeduplicateMetadata: true,
		}
		received.UnmarshalFromRW2 = true
		err = received.Unmarshal(data)
		require.NoError(t, err)

		require.Len(t, received.Metadata, 2)
		require.Equal(t, received.Metadata[0].MetricFamilyName, "my_cool_series")
		require.Equal(t, received.Metadata[0].Type, COUNTER)
		require.Equal(t, received.Metadata[0].Help, "It's a cool series, but old description.")
		require.Equal(t, received.Metadata[0].Unit, "megawatts")
		require.Equal(t, received.Metadata[1].MetricFamilyName, "my_cool_series")
		require.Equal(t, received.Metadata[1].Type, COUNTER)
		require.Equal(t, received.Metadata[1].Help, "It's a cool series, but new description.")
		require.Equal(t, received.Metadata[1].Unit, "megawatts")
	})

	t.Run("per-series created timestamp and per-sample start timestamps are decoded", func(t *testing.T) {
		histogram := func(ts, st int64) Histogram {
			return Histogram{Count: &Histogram_CountInt{CountInt: 1}, ZeroCount: &Histogram_ZeroCountInt{ZeroCountInt: 1}, Timestamp: ts, StartTimestamp: st}
		}
		tc := map[string]struct {
			samples          []Sample
			histograms       []Histogram
			createdTimestamp int64
			// upstream encodes the series with the upstream Remote Write 2.0 types, which have no per-series created timestamp.
			upstream bool

			expectedSampleStartTimestamps    []int64
			expectedHistogramStartTimestamps []int64
			expectedCreatedTimestamp         int64
		}{
			"per-series created timestamp": {
				samples:                       []Sample{{TimestampMs: 2000, Value: 1}, {TimestampMs: 3000, Value: 2}},
				createdTimestamp:              1000,
				expectedSampleStartTimestamps: []int64{0, 0},
				expectedCreatedTimestamp:      1000,
			},
			"per-sample start timestamps": {
				samples:                       []Sample{{TimestampMs: 2000, Value: 1, StartTimestamp: 1000}, {TimestampMs: 3000, Value: 2, StartTimestamp: 2500}},
				upstream:                      true,
				expectedSampleStartTimestamps: []int64{1000, 2500},
			},
			"per-histogram start timestamps": {
				histograms:                       []Histogram{histogram(2000, 1000), histogram(3000, 2500)},
				upstream:                         true,
				expectedHistogramStartTimestamps: []int64{1000, 2500},
			},
			"per-series created timestamp and per-sample start timestamps": {
				samples:                       []Sample{{TimestampMs: 2000, Value: 1, StartTimestamp: 1500}, {TimestampMs: 3000, Value: 2}},
				createdTimestamp:              1000,
				expectedSampleStartTimestamps: []int64{1500, 0},
				expectedCreatedTimestamp:      1000,
			},
		}

		for name, tt := range tc {
			t.Run(name, func(t *testing.T) {
				syms := rw2util.NewSymbolTableBuilder(nil)
				labelsRefs := []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_total")}
				var (
					data []byte
					err  error
				)
				if tt.upstream {
					req := &rw2.Request{Timeseries: []rw2.TimeSeries{{LabelsRefs: labelsRefs}}}
					for _, s := range tt.samples {
						req.Timeseries[0].Samples = append(req.Timeseries[0].Samples, rw2.Sample{Value: s.Value, Timestamp: s.TimestampMs, StartTimestamp: s.StartTimestamp})
					}
					for _, h := range tt.histograms {
						req.Timeseries[0].Histograms = append(req.Timeseries[0].Histograms, rw2.Histogram{
							Count:          &rw2.Histogram_CountInt{CountInt: h.GetCountInt()},
							ZeroCount:      &rw2.Histogram_ZeroCountInt{ZeroCountInt: h.GetZeroCountInt()},
							Timestamp:      h.Timestamp,
							StartTimestamp: h.StartTimestamp,
						})
					}
					req.Symbols = syms.GetSymbols()
					data, err = req.Marshal()
				} else {
					req := &WriteRequest{TimeseriesRW2: []TimeSeriesRW2{{
						LabelsRefs:       labelsRefs,
						Samples:          tt.samples,
						Histograms:       tt.histograms,
						CreatedTimestamp: tt.createdTimestamp,
					}}}
					req.SymbolsRW2 = syms.GetSymbols()
					data, err = req.Marshal()
				}
				require.NoError(t, err)

				received := PreallocWriteRequest{}
				received.UnmarshalFromRW2 = true
				require.NoError(t, received.Unmarshal(data))
				require.Len(t, received.Timeseries, 1)
				ts := received.Timeseries[0]

				var sampleStartTimestamps, histogramStartTimestamps []int64
				for _, s := range ts.Samples {
					sampleStartTimestamps = append(sampleStartTimestamps, s.StartTimestamp)
				}
				for _, h := range ts.Histograms {
					histogramStartTimestamps = append(histogramStartTimestamps, h.StartTimestamp)
				}
				require.Equal(t, tt.expectedSampleStartTimestamps, sampleStartTimestamps)
				require.Equal(t, tt.expectedHistogramStartTimestamps, histogramStartTimestamps)
				require.Equal(t, tt.expectedCreatedTimestamp, ts.CreatedTimestamp)
			})
		}
	})
}

func makeTestRW2WriteRequest(syms *rw2util.SymbolTableBuilder) *WriteRequest {
	req := &WriteRequest{
		TimeseriesRW2: []TimeSeriesRW2{
			{
				LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_total"), syms.GetSymbol("job"), syms.GetSymbol("test_job")},
				Samples: []Sample{
					{
						Value:       123.456,
						TimestampMs: 1234567890,
					},
				},
				Exemplars: []ExemplarRW2{
					{
						Value:      123.456,
						Timestamp:  1234567890,
						LabelsRefs: []uint32{syms.GetSymbol("__name__"), syms.GetSymbol("test_metric_total"), syms.GetSymbol("traceID"), syms.GetSymbol("1234567890abcdef")},
					},
				},
				Metadata: MetadataRW2{
					Type:    METRIC_TYPE_COUNTER,
					HelpRef: syms.GetSymbol("test_metric_help"),
					UnitRef: syms.GetSymbol("test_metric_unit"),
				},
			},
		},
	}
	req.SymbolsRW2 = syms.GetSymbols()

	return req
}

func TestResetSymbolsPage(t *testing.T) {
	page := &[]string{"__name__", "foobar"}

	got := resetSymbolsPage(page)

	require.Same(t, page, got)
	require.Empty(t, *page)
	require.Equal(t, []string{"", ""}, (*page)[:2])
}
