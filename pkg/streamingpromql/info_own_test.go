// SPDX-License-Identifier: AGPL-3.0-only

package streamingpromql

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"

	querierapi "github.com/grafana/mimir/pkg/querier/api"
	"github.com/grafana/mimir/pkg/querier/stats"
)

// fakeOwnResources is the native target_info querier's side of info()'s own mode, for info()'s tests: whether own mode
// applies, the lookup by series' answer, and what info() asked and counted.
type fakeOwnResources struct {
	ownMode     bool
	unavailable bool
	resources   querierapi.NativeSeriesResources
	// byReference answers resources' series by their labels' hashes, as a lookup by reference does, and keys each
	// version with labels by their hash, unless noKeys: distinct labels are distinct resources, as a real key's are at
	// 128-bit odds.
	byReference bool
	noKeys      bool
	// lookupStarted, if set, is closed when the lookup starts.
	lookupStarted chan struct{}

	lookups       [][]*labels.Matcher
	observed      map[string]int
	released      int
	ownModeSelect []bool
	selects       [][]*labels.Matcher
	ownSignatures int
}

type ownResourcesQueryable struct {
	storage.Queryable
	fake *fakeOwnResources
}

func (q ownResourcesQueryable) Querier(mint, maxt int64) (storage.Querier, error) {
	querier, err := q.Queryable.Querier(mint, maxt)
	if err != nil {
		return nil, err
	}
	return ownResourcesQuerier{Querier: querier, fake: q.fake}, nil
}

type ownResourcesQuerier struct {
	storage.Querier
	fake *fakeOwnResources
}

func (q ownResourcesQuerier) Select(ctx context.Context, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	q.fake.ownModeSelect = append(q.fake.ownModeSelect, querierapi.NativeInfoOwnModeFromContext(ctx))
	q.fake.selects = append(q.fake.selects, matchers)
	return q.Querier.Select(ctx, sortSeries, hints, matchers...)
}

func (q ownResourcesQuerier) NativeInfoOwnMode(context.Context) bool { return q.fake.ownMode }

func (q ownResourcesQuerier) NativeSeriesResources(_ context.Context, _ *storage.SelectHints, matchers ...*labels.Matcher) (querierapi.NativeSeriesResources, bool, error) {
	q.fake.lookups = append(q.fake.lookups, matchers)
	if q.fake.lookupStarted != nil {
		close(q.fake.lookupStarted)
	}
	if q.fake.unavailable {
		return querierapi.NativeSeriesResources{}, false, nil
	}
	res := q.fake.resources
	res.Release = func() { q.fake.released++ }
	if q.fake.byReference {
		res.ByReference = true
		res.Series = make([]querierapi.NativeSeriesResource, 0, len(q.fake.resources.Series))
		for _, s := range q.fake.resources.Series {
			versions := slices.Clone(s.Versions)
			for k := range versions {
				if !versions[k].Labels.IsEmpty() && !q.fake.noKeys {
					versions[k].Key = querierapi.NativeResourceKey{Identity: [2]uint64{labels.StableHash(versions[k].Labels)}, HasIdentity: true}
				}
			}
			res.Series = append(res.Series, querierapi.NativeSeriesResource{LabelsHash: labels.StableHash(s.Labels), LabelsHashWithoutName: labels.StableHash(s.Labels.DropMetricName()), Versions: versions})
		}
	}
	return res, true, nil
}

func (q ownResourcesQuerier) ObserveNativeInfoOwnSignatures(count int) { q.fake.ownSignatures += count }

func (q ownResourcesQuerier) ObserveNativeInfoInnerSeries(source string, count int) {
	if q.fake.observed == nil {
		q.fake.observed = map[string]int{}
	}
	q.fake.observed[source] += count
}

// info()'s own mode: each inner series that a lookup by series finds takes its own resource's versions, standing in
// for target_info from the lookup's coverage start on, and every other inner series takes the stored target_info, by
// the join. Every case runs a range query from 0 to 20m at a 1m step, with the 5m lookback.
func TestInfoFunction_OwnMode(t *testing.T) {
	store := promqltest.LoadedStorage(t, `
		load 1m
			up{job="a", instance="x"} 1x20
			up{job="b", instance="y"} 1x20
			up_too{job="a", instance="x"} 1x20
			target_info{job="a", instance="x", host_name="stored-a"} 1x20
			target_info{job="b", instance="y", host_name="stored-b"} 1x20
			build_info{job="a", instance="x", version="1"} 1x20
			old_up{job="c", instance="z"} 1x9
			new_up{job="c", instance="z"} _x15 1x5
			target_info{job="c", instance="z", host_name="stored-c"} 1x20
	`)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	upA := labels.FromStrings("__name__", "up", "instance", "x", "job", "a")
	targetInfoA := func(host string) labels.Labels {
		return labels.FromStrings("__name__", "target_info", "host_name", host, "instance", "x", "job", "a")
	}
	minute := time.Minute.Milliseconds()
	// a's own resource, from versions of hosts over [from, to] in minutes.
	ownA := func(cutover int64, versions ...querierapi.NativeSeriesResourceVersion) querierapi.NativeSeriesResources {
		return querierapi.NativeSeriesResources{CoverageStart: cutover, Series: []querierapi.NativeSeriesResource{{Labels: upA, Versions: versions}}}
	}
	version := func(fromMinute, toMinute int64, host string) querierapi.NativeSeriesResourceVersion {
		return querierapi.NativeSeriesResourceVersion{MinTime: fromMinute * minute, MaxTime: toMinute*minute - 1, Labels: targetInfoA(host)}
	}
	// Its last version lasts until its newest sample, at 20m.
	last := func(fromMinute int64, host string) querierapi.NativeSeriesResourceVersion {
		return querierapi.NativeSeriesResourceVersion{MinTime: fromMinute * minute, MaxTime: 20 * minute, Labels: targetInfoA(host)}
	}

	// The last run's per-query stats.
	var lastStats *stats.SafeStats
	run := func(t *testing.T, fake *fakeOwnResources, query string) map[string][]int64 {
		opts := NewTestEngineOpts()
		opts.InfoSeriesQueryable = func(q storage.Queryable) storage.Queryable { return ownResourcesQueryable{Queryable: q, fake: fake} }
		planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
		require.NoError(t, err)
		engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
		require.NoError(t, err)
		queryStats, ctx := stats.ContextWithEmptyStats(t.Context())
		lastStats = queryStats
		q, err := engine.NewRangeQuery(ctx, store, nil, query, time.UnixMilli(0), time.UnixMilli(20*minute), time.Minute)
		require.NoError(t, err)
		defer q.Close()
		res := q.Exec(ctx)
		require.NoError(t, res.Err)
		matrix, err := res.Matrix()
		require.NoError(t, err)
		return stepsByLabels(matrix)
	}
	steps := func(fromMinute, toMinute int64) []int64 {
		var out []int64
		for m := fromMinute; m <= toMinute; m++ {
			out = append(out, m*minute)
		}
		return out
	}
	// The job matchers of the selects that can read target_info, in the order they run: the main select, then the
	// second.
	targetInfoSelectJobs := func(fake *fakeOwnResources) []string {
		var out []string
		for _, matchers := range fake.selects {
			var name, job *labels.Matcher
			for _, m := range matchers {
				switch m.Name {
				case "__name__":
					name = m
				case "job":
					job = m
				}
			}
			if name != nil && name.Matches("target_info") && job != nil {
				out = append(out, job.String())
			}
		}
		return out
	}
	// info() keeps the inner series' name.
	enriched := func(job, instance, host string, extra ...string) string {
		return labels.FromStrings(append([]string{"__name__", "up", "host_name", host, "instance", instance, "job", job}, extra...)...).String()
	}

	t.Run("own resources the stored target_info's give the join's answer", func(t *testing.T) {
		fake := &fakeOwnResources{ownMode: true, resources: ownA(math.MinInt64, last(0, "stored-a"))}
		own := run(t, fake, `info(up)`)
		// The query's stats count the inner series by what enriched them, which the native metadata prober reads.
		require.Equal(t, uint64(1), lastStats.LoadNativeInfoOwnSeries())
		require.Equal(t, uint64(1), lastStats.LoadNativeInfoJoinSeries())
		require.Equal(t, run(t, &fakeOwnResources{}, `info(up)`), own)
		require.Len(t, fake.lookups, 1)
		require.Equal(t, map[string]int{querierapi.NativeInfoSourceOwn: 1, querierapi.NativeInfoSourceNotReturned: 1}, fake.observed)
		require.Equal(t, 1, fake.released, "the lookup's answers are released once")
		require.NotContains(t, fake.ownModeSelect, false, "every select of info series reads the stored series only")
	})

	t.Run("a version change, and the series the lookup didn't return taking the join", func(t *testing.T) {
		got := run(t, &fakeOwnResources{ownMode: true, resources: ownA(math.MinInt64, version(0, 10, "own-1"), last(10, "own-2"))}, `info(up)`)
		require.Equal(t, map[string][]int64{
			enriched("a", "x", "own-1"):    steps(0, 9),
			enriched("a", "x", "own-2"):    steps(10, 20),
			enriched("b", "y", "stored-b"): steps(0, 20),
		}, got)
	})

	t.Run("a newer version the data-label matchers reject leaves the older one's tail", func(t *testing.T) {
		got := run(t, &fakeOwnResources{ownMode: true, resources: ownA(math.MinInt64, version(0, 10, "own-1"), last(10, "own-2"))}, `info(up, {host_name="own-1"})`)
		// own-1 ends at 10m less a millisecond, and is visible for the lookback after.
		require.Equal(t, map[string][]int64{enriched("a", "x", "own-1"): steps(0, 14)}, got)
	})

	t.Run("before the cutover the stored target_info, and its bridge after it", func(t *testing.T) {
		// The resources cover from 10m on, and a's own version starts at 12m: before 10m, the stored target_info; at
		// 10m and 11m, its last sample before the cutover, within the lookback; from 12m, the own version, and the
		// stored target_info's samples after the cutover never count.
		got := run(t, &fakeOwnResources{ownMode: true, resources: ownA(10*minute, last(12, "own-1"))}, `info(up)`)
		require.Equal(t, steps(0, 11), got[enriched("a", "x", "stored-a")])
		require.Equal(t, steps(12, 20), got[enriched("a", "x", "own-1")])
	})

	t.Run("a version that ends before the cutover doesn't count after it", func(t *testing.T) {
		// own-1 ends at 9m, before the cutover at 10m, and the version after it is unknown: after the cutover, the
		// stored target_info's last sample before it bridges a lookback, as today's native path has it, and then
		// nothing enriches the series.
		unknown := querierapi.NativeSeriesResourceVersion{MinTime: 9 * minute, MaxTime: 20 * minute, Labels: labels.EmptyLabels()}
		got := run(t, &fakeOwnResources{ownMode: true, resources: ownA(10*minute, version(0, 9, "own-1"), unknown)}, `info(up)`)
		require.Equal(t, steps(0, 13), got[enriched("a", "x", "stored-a")])
		require.Equal(t, steps(14, 20), got[upA.String()])
		require.NotContains(t, got, enriched("a", "x", "own-1"))
	})

	t.Run("the main select takes only the targets of the series that take the join", func(t *testing.T) {
		// a's up takes its own resource, and b's, which the lookup didn't return, takes the join. With the whole range
		// after the cutover, there's no second select, so only b's target_info is read; the join reads both.
		join, own := &fakeOwnResources{}, &fakeOwnResources{ownMode: true, resources: ownA(math.MinInt64, last(0, "own-1"))}
		run(t, join, `info(up)`)
		run(t, own, `info(up)`)
		require.Equal(t, []string{`job=~"(a|b)"`}, targetInfoSelectJobs(join))
		require.Equal(t, []string{`job="b"`}, targetInfoSelectJobs(own))
	})

	t.Run("the second select takes every target beside the narrowed main select", func(t *testing.T) {
		// The resources cover from 10m on: a's stored target_info before then comes from the second select, which
		// keeps a's target, while b's comes from the main select, narrowed to b's.
		fake := &fakeOwnResources{ownMode: true, resources: ownA(10*minute, last(12, "own-1"))}
		got := run(t, fake, `info(up)`)
		require.Equal(t, []string{`job="b"`, `job=~"(a|b)"`}, targetInfoSelectJobs(fake))
		require.Equal(t, map[string][]int64{
			enriched("a", "x", "stored-a"): steps(0, 11),
			enriched("a", "x", "own-1"):    steps(12, 20),
			enriched("b", "y", "stored-b"): steps(0, 20),
		}, got)
	})

	t.Run("a data-label selector of other info metrics keeps every target in the main select", func(t *testing.T) {
		// a's up takes build_info from the main select, beside its own resource, so a's target stays in it. The case
		// above checks the answer.
		fake := &fakeOwnResources{ownMode: true, resources: ownA(math.MinInt64, last(0, "own-1"))}
		run(t, fake, `info(up, {__name__=~".+_info"})`)
		require.Equal(t, []string{`job=~"(a|b)"`}, targetInfoSelectJobs(fake))
	})

	t.Run("an offset shifts the version change", func(t *testing.T) {
		// The data-label selector evaluates step T at T less the offset, so own-2, from 10m, is in force from step 15m.
		got := run(t, &fakeOwnResources{ownMode: true, resources: ownA(math.MinInt64, version(0, 10, "own-1"), last(10, "own-2"))}, `info(up offset 5m)`)
		require.Equal(t, steps(5, 14), got[enriched("a", "x", "own-1")])
		require.Equal(t, steps(15, 20), got[enriched("a", "x", "own-2")])
	})

	t.Run("an own series and a joined one of the same target", func(t *testing.T) {
		// up takes its own resource and build_info joins it; up_too, which the lookup didn't return, takes the join:
		// both views of the target use build_info's samples, which go back to the pool once.
		got := run(t, &fakeOwnResources{ownMode: true, resources: ownA(math.MinInt64, last(0, "own-1"))}, `info({__name__=~"up|up_too", job="a"}, {__name__=~".+_info"})`)
		require.Equal(t, steps(0, 20), got[enriched("a", "x", "own-1", "version", "1")])
		require.Equal(t, steps(0, 20), got[labels.FromStrings("__name__", "up_too", "host_name", "stored-a", "instance", "x", "job", "a", "version", "1").String()])
	})

	t.Run("another info metric joins an own series", func(t *testing.T) {
		got := run(t, &fakeOwnResources{ownMode: true, resources: ownA(math.MinInt64, last(0, "own-1"))}, `info(up, {__name__=~".+_info"})`)
		require.Equal(t, steps(0, 20), got[enriched("a", "x", "own-1", "version", "1")])
	})

	for name, tc := range map[string]struct {
		query  string
		fake   *fakeOwnResources
		source string
	}{
		"a shape that doesn't qualify takes the join":              {query: `info(sum by (job, instance) (up))`, source: querierapi.NativeInfoSourceShape},
		"a data-label selector without target_info takes the join": {query: `info(up, {__name__="build_info"})`, source: querierapi.NativeInfoSourceNotTargetInfo},
		"an unavailable lookup takes the join":                     {query: `info(up)`, fake: &fakeOwnResources{ownMode: true, unavailable: true, resources: ownA(math.MinInt64, last(0, "own-1"))}, source: querierapi.NativeInfoSourceUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			fake := tc.fake
			if fake == nil {
				fake = &fakeOwnResources{ownMode: true, resources: ownA(math.MinInt64, last(0, "own-1"))}
			}
			require.Equal(t, run(t, &fakeOwnResources{}, tc.query), run(t, fake, tc.query))
			require.Equal(t, map[string]int{tc.source: 2}, fake.observed)
		})
	}

	t.Run("by reference, inner series match the lookup's by their labels' hashes", func(t *testing.T) {
		// An inner series that kept its name matches by the full hash; one that lost it, to abs, by the hash without
		// the name. Either way it takes its own resource, as by labels.
		for _, query := range []string{`info(up)`, `info(abs(up))`} {
			byLabels := &fakeOwnResources{ownMode: true, resources: ownA(math.MinInt64, version(0, 10, "own-1"), last(10, "own-2"))}
			byReference := &fakeOwnResources{ownMode: true, resources: byLabels.resources, byReference: true}
			require.Equal(t, run(t, byLabels, query), run(t, byReference, query), query)
			require.Equal(t, map[string]int{querierapi.NativeInfoSourceOwn: 1, querierapi.NativeInfoSourceNotReturned: 1}, byReference.observed, query)
		}
	})

	t.Run("own series share a signature when their versions agree at every step", func(t *testing.T) {
		// a's up and up_too take their own resources from the cutover at 2m on, and b's up the join. up's versions
		// start before the query's start and up_too's after it, both before the cutover, and up_too's newest sample is
		// 10s before up's, within the step. Each changes from own-1 to another version, up's at 10m.
		upTooA := labels.FromStrings("__name__", "up_too", "instance", "x", "job", "a")
		second := time.Second.Milliseconds()
		query := `info({__name__=~"up|up_too"})`
		for name, tc := range map[string]struct {
			// up_too's change, and its second version's host.
			upTooChange int64
			upTooHost   string
			noKeys      bool
			// The signatures own mode builds by reference; by labels, it builds one a series.
			signatures int
		}{
			"a change within the same step":   {upTooChange: 9*minute + 40*second, upTooHost: "own-2", signatures: 1},
			"a change at another step":        {upTooChange: 10*minute + 30*second, upTooHost: "own-2", signatures: 2},
			"a change to another resource":    {upTooChange: 10 * minute, upTooHost: "own-3", signatures: 2},
			"versions with labels and no key": {upTooChange: 10 * minute, upTooHost: "own-2", noKeys: true, signatures: 2},
		} {
			t.Run(name, func(t *testing.T) {
				res := querierapi.NativeSeriesResources{CoverageStart: 2 * minute, Series: []querierapi.NativeSeriesResource{
					{Labels: upA, Versions: []querierapi.NativeSeriesResourceVersion{
						{MinTime: -10 * minute, MaxTime: 10*minute - 1, Labels: targetInfoA("own-1")},
						{MinTime: 10 * minute, MaxTime: 15 * minute, Labels: targetInfoA("own-2")},
					}},
					{Labels: upTooA, Versions: []querierapi.NativeSeriesResourceVersion{
						{MinTime: minute, MaxTime: tc.upTooChange - 1, Labels: targetInfoA("own-1")},
						{MinTime: tc.upTooChange, MaxTime: 15*minute - 10*second, Labels: targetInfoA(tc.upTooHost)},
					}},
				}}
				byLabels := &fakeOwnResources{ownMode: true, resources: res}
				byReference := &fakeOwnResources{ownMode: true, resources: res, byReference: true, noKeys: tc.noKeys}
				require.Equal(t, run(t, byLabels, query), run(t, byReference, query))
				require.Equal(t, 2, byLabels.ownSignatures, "a lookup by labels shares none")
				require.Equal(t, tc.signatures, byReference.ownSignatures)
			})
		}
	})

	t.Run("a renamed metric's inner series takes the join", func(t *testing.T) {
		// old_up's and new_up's series lose their names to abs, and as they don't overlap, deduplication merges them
		// into one inner series: the lookup returns both, which share its labels, and it can't tell which one's
		// resource is in force.
		query := `info(abs({__name__=~"old_up|new_up"}))`
		ownC := func(name string) querierapi.NativeSeriesResource {
			return querierapi.NativeSeriesResource{
				Labels:   labels.FromStrings("__name__", name, "instance", "z", "job", "c"),
				Versions: []querierapi.NativeSeriesResourceVersion{{MinTime: 0, MaxTime: 20 * minute, Labels: labels.FromStrings("__name__", "target_info", "host_name", "own-c", "instance", "z", "job", "c")}},
			}
		}
		join := run(t, &fakeOwnResources{}, query)
		require.Len(t, join, 1)
		for _, byReference := range []bool{false, true} {
			fake := &fakeOwnResources{ownMode: true, resources: querierapi.NativeSeriesResources{CoverageStart: math.MinInt64, Series: []querierapi.NativeSeriesResource{ownC("old_up"), ownC("new_up")}}, byReference: byReference}
			require.Equal(t, join, run(t, fake, query))
			require.Equal(t, map[string]int{querierapi.NativeInfoSourceMerged: 1}, fake.observed)
		}
	})

	t.Run("a lookup no inner series needs is released", func(t *testing.T) {
		// The lookup starts before the inner select, so it's made even though the inner selector matches nothing.
		fake := &fakeOwnResources{ownMode: true, resources: ownA(math.MinInt64, last(0, "own-1"))}
		require.Empty(t, run(t, fake, `info(up{job="none"})`))
		require.Len(t, fake.lookups, 1, "the lookup starts before the inner series are known")
		require.Equal(t, 1, fake.released)
	})

	t.Run("own mode off makes no lookup", func(t *testing.T) {
		fake := &fakeOwnResources{resources: ownA(math.MinInt64, last(0, "own-1"))}
		run(t, fake, `info(up)`)
		require.Empty(t, fake.lookups)
		require.NotContains(t, fake.ownModeSelect, true)
	})
}

// Two stored target_info series of one job and instance, with samples at the same times, make the join fail; an own
// series never reads the stored target_info after the cutover, so with the whole range after it, it takes its own.
func TestInfoFunction_OwnModeCollidingStoredTargetInfo(t *testing.T) {
	store := promqltest.LoadedStorage(t, `
		load 1m
			up{job="a", instance="x"} 1x20
			target_info{job="a", instance="x", host_name="one"} 1x20
			target_info{job="a", instance="x", host_name="two"} 1x20
	`)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	upA := labels.FromStrings("__name__", "up", "instance", "x", "job", "a")
	own := labels.FromStrings("__name__", "target_info", "host_name", "own", "instance", "x", "job", "a")
	fake := &fakeOwnResources{ownMode: true, resources: querierapi.NativeSeriesResources{
		CoverageStart: math.MinInt64,
		Series:        []querierapi.NativeSeriesResource{{Labels: upA, Versions: []querierapi.NativeSeriesResourceVersion{{MinTime: 0, MaxTime: 20 * time.Minute.Milliseconds(), Labels: own}}}},
	}}
	query := func(fake *fakeOwnResources) (promql.Matrix, error) {
		opts := NewTestEngineOpts()
		opts.InfoSeriesQueryable = func(q storage.Queryable) storage.Queryable { return ownResourcesQueryable{Queryable: q, fake: fake} }
		planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
		require.NoError(t, err)
		engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
		require.NoError(t, err)
		q, err := engine.NewRangeQuery(t.Context(), store, nil, `info(up)`, time.UnixMilli(0), time.UnixMilli(20*time.Minute.Milliseconds()), time.Minute)
		require.NoError(t, err)
		defer q.Close()
		res := q.Exec(t.Context())
		if res.Err != nil {
			return nil, res.Err
		}
		return res.Matrix()
	}

	_, err := query(&fakeOwnResources{})
	require.ErrorContains(t, err, "found duplicate series for info metric", "the join")
	matrix, err := query(fake)
	require.NoError(t, err)
	require.Len(t, matrix, 1)
	require.Equal(t, "own", matrix[0].Metric.Get("host_name"))

	// In own mode, an inner series the lookup didn't return takes the join, which fails as the join does, and the
	// failed query gives back every info series' samples once: own mode holds them, not its signatures.
	_, err = query(&fakeOwnResources{ownMode: true, resources: querierapi.NativeSeriesResources{CoverageStart: math.MinInt64}})
	require.ErrorContains(t, err, "found duplicate series for info metric", "own mode's join")
}

// The lookup by series needs only the plan, not the inner series, so it runs beside the inner select rather than after
// it. Here the inner select waits for the lookup to start, which a lookup after the inner select never would.
func TestInfoFunction_OwnModeLookupBesideInnerSelect(t *testing.T) {
	store := promqltest.LoadedStorage(t, `
		load 1m
			up{job="a", instance="x"} 1x20
	`)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	upA := labels.FromStrings("__name__", "up", "instance", "x", "job", "a")
	own := labels.FromStrings("__name__", "target_info", "host_name", "own", "instance", "x", "job", "a")
	fake := &fakeOwnResources{ownMode: true, lookupStarted: make(chan struct{}), resources: querierapi.NativeSeriesResources{
		CoverageStart: math.MinInt64,
		Series:        []querierapi.NativeSeriesResource{{Labels: upA, Versions: []querierapi.NativeSeriesResourceVersion{{MinTime: 0, MaxTime: 20 * time.Minute.Milliseconds(), Labels: own}}}},
	}}
	opts := NewTestEngineOpts()
	opts.InfoSeriesQueryable = func(q storage.Queryable) storage.Queryable { return ownResourcesQueryable{Queryable: q, fake: fake} }
	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)
	queryable := waitingQueryable{Queryable: store, wait: fake.lookupStarted}
	q, err := engine.NewRangeQuery(t.Context(), queryable, nil, `info(up)`, time.UnixMilli(0), time.UnixMilli(20*time.Minute.Milliseconds()), time.Minute)
	require.NoError(t, err)
	defer q.Close()
	res := q.Exec(t.Context())
	require.NoError(t, res.Err)
	matrix, err := res.Matrix()
	require.NoError(t, err)
	require.Len(t, matrix, 1)
	require.Equal(t, "own", matrix[0].Metric.Get("host_name"))
	require.Equal(t, 1, fake.released)
}

// waitingQueryable's selects wait for wait to be closed, and fail after a while rather than hang the test.
type waitingQueryable struct {
	storage.Queryable
	wait chan struct{}
}

func (q waitingQueryable) Querier(mint, maxt int64) (storage.Querier, error) {
	querier, err := q.Queryable.Querier(mint, maxt)
	if err != nil {
		return nil, err
	}
	return waitingQuerier{Querier: querier, wait: q.wait}, nil
}

type waitingQuerier struct {
	storage.Querier
	wait chan struct{}
}

func (q waitingQuerier) Select(ctx context.Context, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	select {
	case <-q.wait:
	case <-time.After(10 * time.Second):
		return storage.ErrSeriesSet(errors.New("the select waited for the lookup in vain"))
	}
	return q.Querier.Select(ctx, sortSeries, hints, matchers...)
}

func stepsByLabels(matrix promql.Matrix) map[string][]int64 {
	out := map[string][]int64{}
	for _, s := range matrix {
		for _, p := range s.Floats {
			out[s.Metric.String()] = append(out[s.Metric.String()], p.T)
		}
	}
	return out
}
