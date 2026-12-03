// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"context"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/prometheus/prometheus/model/exemplar"
	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Two exemplars of a series with the same timestamp and value, and different labels, are ordered by their labels'
// hash, like Prometheus's: the one that comes second is kept or rejected as out of order as in Prometheus's head, in
// two appends as in one.
func TestEngineExemplarSameTimestampTieBreakMatchesPrometheus(t *testing.T) {
	const ts = int64(10) * 3_600_000
	pairs := [][2]string{{"a", "b"}, {"b", "a"}, {"a", "c"}, {"c", "a"}, {"x", "y"}, {"y", "x"}, {"1", "2"}, {"2", "1"}, {"abc", "abd"}, {"abd", "abc"}}
	for _, inOneAppend := range []bool{false, true} {
		for _, pair := range pairs {
			t.Run(fmt.Sprintf("%s then %s, in one append %v", pair[0], pair[1], inOneAppend), func(t *testing.T) {
				ctx := context.Background()
				opts := differentialOptions{maxExemplars: 100}
				engine := openEngine(t, t.TempDir(), opts, nil)
				t.Cleanup(func() { require.NoError(t, engine.Close()) })
				reference := openPrometheus(t, t.TempDir(), opts, nil)
				t.Cleanup(func() { require.NoError(t, reference.db.Close()) })
				heads := [2]headUnderTest{reference, engine}
				lset := promlabels.FromStrings("__name__", "metric")
				exemplarOf := func(trace string) exemplar.Exemplar {
					return exemplar.Exemplar{Labels: promlabels.FromStrings("trace_id", trace), Value: 1, Ts: ts, HasTs: true}
				}
				var errs [2][]string
				for side, head := range heads {
					app := head.Appender(ctx)
					ref, err := app.Append(0, lset, 0, ts, 1, nil, nil, storage.AppendV2Options{})
					require.NoError(t, err)
					if inOneAppend {
						_, err = app.AppendExemplars(ref, lset, []exemplar.Exemplar{exemplarOf(pair[0]), exemplarOf(pair[1])})
						errs[side] = append(errs[side], fmt.Sprint(err))
						require.NoError(t, app.Commit())
						continue
					}
					_, err = app.AppendExemplars(ref, lset, []exemplar.Exemplar{exemplarOf(pair[0])})
					errs[side] = append(errs[side], fmt.Sprint(err))
					require.NoError(t, app.Commit())
					app = head.Appender(ctx)
					_, err = app.AppendExemplars(ref, lset, []exemplar.Exemplar{exemplarOf(pair[1])})
					errs[side] = append(errs[side], fmt.Sprint(err))
					require.NoError(t, app.Commit())
				}
				assert.Equal(t, errs[0], errs[1], "the exemplar appends' errors")
				assert.Equal(t, storedExemplars(t, reference), storedExemplars(t, engine), "the stored exemplars")
			})
		}
	}
}

// Prometheus's exemplar storage rejects an exemplar with a label name twice, which the distributor doesn't check.
func TestEngineExemplarDuplicateLabelNamesMatchesPrometheus(t *testing.T) {
	const ts = int64(10) * 3_600_000
	ctx := context.Background()
	opts := differentialOptions{maxExemplars: 100}
	engine := openEngine(t, t.TempDir(), opts, nil)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	reference := openPrometheus(t, t.TempDir(), opts, nil)
	t.Cleanup(func() { require.NoError(t, reference.db.Close()) })
	lset := promlabels.FromStrings("__name__", "metric")
	var builder promlabels.ScratchBuilder
	builder.Add("trace_id", "a")
	builder.Add("trace_id", "b")
	duplicated := builder.Labels()
	_, dup := duplicated.HasDuplicateLabelNames()
	require.True(t, dup)
	var errs [2]string
	for side, head := range [2]headUnderTest{reference, engine} {
		app := head.Appender(ctx)
		ref, err := app.Append(0, lset, 0, ts, 1, nil, nil, storage.AppendV2Options{})
		require.NoError(t, err)
		_, err = app.AppendExemplars(ref, lset, []exemplar.Exemplar{{Labels: duplicated, Value: 1, Ts: ts, HasTs: true}})
		errs[side] = fmt.Sprint(err)
		require.NoError(t, app.Commit())
	}
	assert.Equal(t, errs[0], errs[1], "the exemplar append's error")
	assert.Equal(t, storedExemplars(t, reference), storedExemplars(t, engine), "the stored exemplars")
}

func storedExemplars(t *testing.T, head headUnderTest) []string {
	q, err := head.ExemplarQuerier(context.Background())
	require.NoError(t, err)
	results, err := q.Select(math.MinInt64, math.MaxInt64, []*promlabels.Matcher{promlabels.MustNewMatcher(promlabels.MatchRegexp, "__name__", ".+")})
	require.NoError(t, err)
	var out []string
	for _, result := range results {
		for _, e := range result.Exemplars {
			out = append(out, fmt.Sprintf("%s %s %v %d", result.SeriesLabels, e.Labels, e.Value, e.Ts))
		}
	}
	slices.Sort(out)
	return out
}
