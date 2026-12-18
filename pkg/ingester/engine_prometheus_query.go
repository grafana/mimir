// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/ingester/ingester.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package ingester

import (
	"context"
	"fmt"

	"github.com/pkg/errors"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/index"

	"github.com/grafana/mimir/pkg/ingester/activeseries"
	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/mimirpb"
)

func (e *prometheusEngine) queryStream(hints *storage.SelectHints, matchers []*labels.Matcher, unordered bool, batchSize uint64, stream client.Ingester_QueryStreamServer) (streamStats, error) {
	q, err := e.ChunkQuerier(hints.Start, hints.End, unordered)
	if err != nil {
		return streamStats{}, err
	}
	// The querier must remain open until we've finished streaming chunks.
	defer q.Close()
	allSeries, count, err := sendStreamingQuerySeries(stream.Context(), q, hints, matchers, stream)
	if err != nil {
		return streamStats{}, err
	}
	samples, chunks, batches, err := sendStreamingQueryChunks(allSeries, stream, batchSize)
	return streamStats{Series: count, Samples: samples, Chunks: chunks, Batches: batches}, err
}

func (e *prometheusEngine) queryActiveSeries(ctx context.Context, matchers []*labels.Matcher, isNativeHistogram bool, stream client.Ingester_ActiveSeriesServer) error {
	idx, err := e.Head().Index()
	if err != nil {
		return fmt.Errorf("error getting index: %w", err)
	}

	defer idx.Close()
	postings, err := getPostings(ctx, e, idx, matchers, isNativeHistogram)
	if err != nil {
		return fmt.Errorf("error listing active series: %w", err)
	}

	buf := labels.NewScratchBuilder(10)
	resp := &client.ActiveSeriesResponse{}
	currentSize := 0
	for postings.Next() {
		seriesRef, count := postings.AtBucketCount()
		err = idx.Series(seriesRef, &buf, nil)
		if err != nil {
			// Postings may be stale. Skip if no underlying series exists.
			if errors.Is(err, storage.ErrNotFound) {
				continue
			}
			return fmt.Errorf("error getting series: %w", err)
		}
		m := &mimirpb.Metric{Labels: mimirpb.FromLabelsToLabelAdapters(buf.Labels())}
		mSize := m.Size()
		if isNativeHistogram {
			mSize += 8 // 8 bytes for the bucket count.
		}
		if currentSize+mSize > activeSeriesMaxSizeBytes {
			if err := client.SendActiveSeriesResponse(stream, resp); err != nil {
				return fmt.Errorf("error sending response: %w", err)
			}
			resp = &client.ActiveSeriesResponse{}
			currentSize = 0
		}
		resp.Metric = append(resp.Metric, m)
		if isNativeHistogram {
			resp.BucketCount = append(resp.BucketCount, uint64(count))
		}
		currentSize += mSize
	}
	if err := postings.Err(); err != nil {
		return fmt.Errorf("error iterating over series: %w", err)
	}

	if len(resp.Metric) > 0 {
		if err := client.SendActiveSeriesResponse(stream, resp); err != nil {
			return fmt.Errorf("error sending response: %w", err)
		}
	}

	return nil
}

func (e *prometheusEngine) queryLabelNamesAndValues(matchers []*labels.Matcher, activeOnly bool, stream client.Ingester_LabelNamesAndValuesServer) error {
	index, err := e.Head().Index()
	if err != nil {
		return err
	}
	defer index.Close()

	valueFilter := func(name, value string) (bool, error) {
		if !activeOnly {
			return true, nil
		}
		return activeseries.IsLabelValueActive(stream.Context(), index, e.activeSeries, name, value)
	}
	return labelNamesAndValues(index, matchers, labelNamesAndValuesTargetSizeBytes, stream, valueFilter)
}

func (e *prometheusEngine) queryLabelValuesCardinality(names []string, matchers []*labels.Matcher, activeOnly bool, srv client.Ingester_LabelValuesCardinalityServer) error {
	idx, err := e.Head().Index()
	if err != nil {
		return err
	}
	defer idx.Close()

	postingsForMatchersFn := tsdb.PostingsForMatchers
	if activeOnly {
		postingsForMatchersFn = func(ctx context.Context, ix tsdb.IndexPostingsReader, ms ...*labels.Matcher) (index.Postings, error) {
			postings, err := tsdb.PostingsForMatchers(ctx, ix, ms...)
			if err != nil {
				return nil, err
			}
			return activeseries.NewPostings(e.activeSeries, postings), nil
		}
	}
	return labelValuesCardinality(names, matchers, idx, postingsForMatchersFn, labelValuesCardinalityTargetSizeBytes, e.computeWorkerPool, e.userID, e.labelValuesChunkSize, srv)
}
