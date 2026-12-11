// SPDX-License-Identifier: AGPL-3.0-only

package querier

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/gogo/protobuf/proto"
	prototypes "github.com/gogo/protobuf/types"
	"github.com/grafana/dskit/concurrency"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/frontend/v2/frontendv2pb"
	"github.com/grafana/mimir/pkg/querier/querierpb"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/propagation"
	"github.com/grafana/mimir/pkg/util/rootqueryid"
)

func TestDispatcher_ResponseStats(t *testing.T) {
	storage := promqltest.LoadedStorage(t, `
		load 10s
			test_metric{idx="0"} 0+1x2
			test_metric{idx="1"} {{schema:0 sum:4 count:4 buckets:[1 2 1]}}x2
			test_metric{idx="2"} 1 {{schema:0 sum:4 count:4 buckets:[1 2 1]}} 2
	`)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	instantTimeRange := types.NewInstantQueryTimeRange(timestamp.Time(20_000))
	rangeTimeRange := types.NewRangeQueryTimeRange(timestamp.Time(0), timestamp.Time(20_000), 10*time.Second)

	testCases := map[string]struct {
		expression              string
		timeRange               types.QueryTimeRange
		nodePaths               [][]string
		seriesMetadataBatchSize uint64
		failOnMessage           int
		expectedSeries          uint64
		expectedSamples         uint64
	}{
		"instant vector with floats and histograms": {
			expression:      "test_metric",
			timeRange:       instantTimeRange,
			expectedSeries:  3,
			expectedSamples: 3,
		},
		"range query with floats and histograms": {
			expression:      "test_metric",
			timeRange:       rangeTimeRange,
			expectedSeries:  3,
			expectedSamples: 9,
		},
		"batched metadata does not repeat the total series count": {
			expression:              "test_metric",
			timeRange:               rangeTimeRange,
			seriesMetadataBatchSize: 2,
			expectedSeries:          3,
			expectedSamples:         9,
		},
		"empty result": {
			expression: "missing_metric",
			timeRange:  rangeTimeRange,
		},
		"instant range vector": {
			expression:      "test_metric[11s]",
			timeRange:       instantTimeRange,
			expectedSeries:  3,
			expectedSamples: 6,
		},
		"overlapping range vector steps count repeated samples": {
			expression: "last_over_time(test_metric[11s])",
			timeRange:  rangeTimeRange,
			nodePaths: [][]string{
				{"FunctionCall: last_over_time(...)", `MatrixSelector: {__name__="test_metric"}[11s]`},
			},
			expectedSeries:  3,
			expectedSamples: 15,
		},
		"multiple nodes count repeated series": {
			expression: "test_metric + test_metric offset 1ms",
			timeRange:  rangeTimeRange,
			nodePaths: [][]string{
				{"BinaryExpression: LHS + RHS, hints exclude ()", `LHS: VectorSelector: {__name__="test_metric"}`},
				{"BinaryExpression: LHS + RHS, hints exclude ()", `RHS: VectorSelector: {__name__="test_metric"} offset 1ms`},
			},
			expectedSeries:  6,
			expectedSamples: 15,
		},
		"scalar instant query": {
			expression:      "42",
			timeRange:       instantTimeRange,
			expectedSeries:  1,
			expectedSamples: 1,
		},
		"scalar range query": {
			expression:      "42",
			timeRange:       rangeTimeRange,
			expectedSeries:  1,
			expectedSamples: 3,
		},
		"string result": {
			expression:      `"example"`,
			timeRange:       instantTimeRange,
			expectedSeries:  1,
			expectedSamples: 1,
		},
		"failure before any response": {
			expression:              "test_metric",
			timeRange:               rangeTimeRange,
			seriesMetadataBatchSize: 2,
			failOnMessage:           1,
		},
		"failure after partial metadata": {
			expression:              "test_metric",
			timeRange:               rangeTimeRange,
			seriesMetadataBatchSize: 2,
			failOnMessage:           2,
			expectedSeries:          2,
		},
		"failure before any samples": {
			expression:              "test_metric",
			timeRange:               rangeTimeRange,
			seriesMetadataBatchSize: 2,
			failOnMessage:           3,
			expectedSeries:          3,
		},
		"failure after partial samples": {
			expression:              "test_metric",
			timeRange:               rangeTimeRange,
			seriesMetadataBatchSize: 2,
			failOnMessage:           4,
			expectedSeries:          3,
			expectedSamples:         6,
		},
		"failure writing completion preserves counts": {
			expression:              "test_metric",
			timeRange:               rangeTimeRange,
			seriesMetadataBatchSize: 2,
			failOnMessage:           5,
			expectedSeries:          3,
			expectedSamples:         9,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			logs := &concurrency.SyncBuffer{}
			opts := streamingpromql.NewTestEngineOpts()
			opts.Pedantic = true
			opts.Logger = log.NewLogfmtLogger(logs)

			planner, err := streamingpromql.NewQueryPlanner(opts, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
			require.NoError(t, err)
			engine, err := streamingpromql.NewEngine(opts, stats.NewQueryMetrics(nil), planner)
			require.NoError(t, err)

			_, ctx := stats.ContextWithEmptyStats(t.Context())
			ctx = user.InjectOrgID(ctx, "test")
			ctx = rootqueryid.ContextWithID(ctx, "test-root-query-id")

			nodePaths := tc.nodePaths
			if len(nodePaths) == 0 {
				nodePaths = [][]string{nil}
			}

			req := createQueryRequestForSpecificNodes(t, ctx, planner, tc.expression, tc.timeRange, false, true, 2, nodePaths...)
			body := &querierpb.EvaluateQueryRequest{}
			require.NoError(t, prototypes.UnmarshalAny(req, body))
			body.SeriesMetadataBatchSize = tc.seriesMetadataBatchSize
			req, err = prototypes.MarshalAny(body)
			require.NoError(t, err)

			reg, requestMetrics, serverMetrics := newMetrics()
			stream := &responseStatsTestStream{
				mockQueryResultStream: mockQueryResultStream{
					t:     t,
					route: "querierpb.EvaluateQueryRequest",
					reg:   reg,
				},
				failOnMessage: tc.failOnMessage,
			}
			dispatcher := NewDispatcher(engine, storage, requestMetrics, serverMetrics, &propagation.NoopExtractor{}, opts.Logger)
			dispatcher.HandleProtobuf(ctx, req, nil, stream)

			// Check sizes against serialized payloads accepted by the stream, excluding response wrappers.
			var expectedSeriesBytes, expectedSamplesBytes uint64
			for _, message := range stream.messages {
				var payload proto.Message
				isSeriesMetadata := false

				switch m := message.GetEvaluateQueryResponse().GetMessage().(type) {
				case *querierpb.EvaluateQueryResponse_SeriesMetadata:
					payload = m.SeriesMetadata
					isSeriesMetadata = true
				case *querierpb.EvaluateQueryResponse_InstantVectorSeriesData:
					payload = m.InstantVectorSeriesData
				case *querierpb.EvaluateQueryResponse_RangeVectorStepData:
					payload = m.RangeVectorStepData
				case *querierpb.EvaluateQueryResponse_ScalarValue:
					payload = m.ScalarValue
				case *querierpb.EvaluateQueryResponse_StringValue:
					payload = m.StringValue
				default:
					continue
				}

				encoded, err := proto.Marshal(payload)
				require.NoError(t, err)

				if isSeriesMetadata {
					expectedSeriesBytes += uint64(len(encoded))
				} else {
					expectedSamplesBytes += uint64(len(encoded))
				}
			}

			var evaluationLogs []string
			for line := range strings.SplitSeq(logs.String(), "\n") {
				if strings.Contains(line, `msg="evaluation stats"`) {
					evaluationLogs = append(evaluationLogs, line)
				}
			}

			require.Len(t, evaluationLogs, 1, logs.String())
			line := evaluationLogs[0]
			require.Contains(t, line, "root_query_id=test-root-query-id ")
			require.Contains(t, line, fmt.Sprintf("remoteResponseSeriesCount=%d ", tc.expectedSeries))
			require.Contains(t, line, fmt.Sprintf("remoteResponseSamplesCount=%d ", tc.expectedSamples))
			require.Contains(t, line, fmt.Sprintf("remoteResponseSeriesBytes=%d ", expectedSeriesBytes))
			require.Contains(t, line, fmt.Sprintf("remoteResponseSamplesBytes=%d ", expectedSamplesBytes))
			require.NotContains(t, line, "response_series_count")
			require.NotContains(t, line, "response_samples_count")

			lastMessage := stream.messages[len(stream.messages)-1]
			if tc.failOnMessage > 0 {
				require.Contains(t, line, `status=failed err="test stream write failed"`)
				require.Equal(t, "test stream write failed", lastMessage.GetError().Message)
			} else {
				require.Contains(t, line, "status=success ")
				completion := lastMessage.GetEvaluateQueryResponse().GetEvaluationCompleted()
				require.NotNil(t, completion)
				require.Equal(t, tc.expectedSeries, completion.Stats.RemoteResponseSeriesCount)
				require.Equal(t, tc.expectedSamples, completion.Stats.RemoteResponseSamplesCount)
				require.Equal(t, expectedSeriesBytes, completion.Stats.RemoteResponseSeriesBytes)
				require.Equal(t, expectedSamplesBytes, completion.Stats.RemoteResponseSamplesBytes)
			}
		})
	}
}

// Derive completion stats from the expected response fixtures, independently of the dispatcher output.
func populateExpectedRemoteResponseStats(t *testing.T, messages []*frontendv2pb.QueryResultStreamRequest) {
	t.Helper()
	var series, samples, seriesBytes, samplesBytes uint64
	for _, message := range messages {
		var payload proto.Message
		isSeriesMetadata := false
		switch m := message.GetEvaluateQueryResponse().GetMessage().(type) {
		case *querierpb.EvaluateQueryResponse_SeriesMetadata:
			series += uint64(len(m.SeriesMetadata.Series))
			payload = m.SeriesMetadata
			isSeriesMetadata = true
		case *querierpb.EvaluateQueryResponse_InstantVectorSeriesData:
			for _, s := range m.InstantVectorSeriesData.Series {
				samples += uint64(len(s.Floats) + len(s.Histograms))
			}
			payload = m.InstantVectorSeriesData
		case *querierpb.EvaluateQueryResponse_RangeVectorStepData:
			samples += uint64(len(m.RangeVectorStepData.Floats) + len(m.RangeVectorStepData.Histograms))
			payload = m.RangeVectorStepData
		case *querierpb.EvaluateQueryResponse_ScalarValue:
			series++
			samples += uint64(len(m.ScalarValue.Values))
			payload = m.ScalarValue
		case *querierpb.EvaluateQueryResponse_StringValue:
			series++
			samples++
			payload = m.StringValue
		case *querierpb.EvaluateQueryResponse_EvaluationCompleted:
			m.EvaluationCompleted.Stats.RemoteResponseSeriesCount = series
			m.EvaluationCompleted.Stats.RemoteResponseSamplesCount = samples
			m.EvaluationCompleted.Stats.RemoteResponseSeriesBytes = seriesBytes
			m.EvaluationCompleted.Stats.RemoteResponseSamplesBytes = samplesBytes
			continue
		default:
			continue
		}

		encoded, err := proto.Marshal(payload)
		require.NoError(t, err)
		if isSeriesMetadata {
			seriesBytes += uint64(len(encoded))
		} else {
			samplesBytes += uint64(len(encoded))
		}
	}
}

type responseStatsTestStream struct {
	mockQueryResultStream
	failOnMessage int
	writes        int
}

func (s *responseStatsTestStream) Write(ctx context.Context, request *frontendv2pb.QueryResultStreamRequest) error {
	s.writes++
	if s.writes == s.failOnMessage {
		return errors.New("test stream write failed")
	}

	return s.mockQueryResultStream.Write(ctx, request)
}
