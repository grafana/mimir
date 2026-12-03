// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"context"
	"fmt"
	"math"
	"testing"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The ingester passes the matchers of label names, label values, series and label names and values requests to the
// TSDB as they are: Prometheus's head reads a matcher on __query_shard__ as one on an ordinary label, which no series
// has.
func TestEngineQueryShardMatcherInLabelLookupsMatchesPrometheus(t *testing.T) {
	const base = int64(10) * 3_600_000
	ctx := context.Background()
	engine := openEngine(t, t.TempDir(), differentialOptions{}, nil)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	reference := openPrometheus(t, t.TempDir(), differentialOptions{}, nil)
	t.Cleanup(func() { require.NoError(t, reference.db.Close()) })
	heads := [2]headUnderTest{reference, engine}
	for _, head := range heads {
		app := head.Appender(ctx)
		for n := range 20 {
			_, err := app.Append(0, promlabels.FromStrings("__name__", "metric", "pod", fmt.Sprint(n)), 0, base, 1, nil, nil, storage.AppendV2Options{})
			require.NoError(t, err)
		}
		require.NoError(t, app.Commit())
	}
	for _, shard := range []string{"1_of_2", "2_of_2", "invalid", "0_of_2"} {
		t.Run(shard, func(t *testing.T) {
			matchers := []*promlabels.Matcher{
				promlabels.MustNewMatcher(promlabels.MatchEqual, "__name__", "metric"),
				promlabels.MustNewMatcher(promlabels.MatchEqual, "__query_shard__", shard),
			}
			type lookups struct {
				labelNames, labelValues, series, indexNames, indexValues []string
				labelNamesErr, labelValuesErr, seriesErr, indexErr       string
			}
			var got [2]lookups
			for side, head := range heads {
				q, err := head.Querier(math.MinInt64, math.MaxInt64)
				require.NoError(t, err)
				names, _, err := q.LabelNames(ctx, nil, matchers...)
				got[side].labelNames, got[side].labelNamesErr = nonNil(names), fmt.Sprint(err)
				values, _, err := q.LabelValues(ctx, "pod", nil, matchers...)
				got[side].labelValues, got[side].labelValuesErr = nonNil(values), fmt.Sprint(err)
				set := q.Select(ctx, true, &storage.SelectHints{Start: math.MinInt64, End: math.MaxInt64, Func: "series"}, matchers...)
				got[side].series = []string{}
				for set.Next() {
					got[side].series = append(got[side].series, set.At().Labels().String())
				}
				got[side].seriesErr = fmt.Sprint(set.Err())
				require.NoError(t, q.Close())

				ix, err := head.Index()
				require.NoError(t, err)
				indexNames, namesErr := ix.LabelNames(ctx, matchers...)
				indexValues, valuesErr := ix.LabelValues(ctx, "pod", nil, matchers...)
				got[side].indexNames, got[side].indexValues = nonNil(indexNames), nonNil(indexValues)
				got[side].indexErr = fmt.Sprint(namesErr, valuesErr)
				require.NoError(t, ix.Close())
			}
			assert.Equal(t, got[0], got[1], "Prometheus, then the engine")
		})
	}
}
