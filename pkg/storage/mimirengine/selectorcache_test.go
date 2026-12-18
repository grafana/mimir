// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/labels"
)

func TestSelectorIDIsOfTheMatchersInAnyOrder(t *testing.T) {
	compile := func(matchers ...LabelMatcher) []compiledMatcher {
		compiled, err := compileMatchers(matchers)
		require.NoError(t, err)
		return compiled
	}
	name, job, zone := matcher(0, "__name__", "metric"), matcher(0, "job", "api"), matcher(2, "zone", "eu-.*")
	require.Equal(t, selectorID(compile(name, job, zone)), selectorID(compile(zone, name, job)))
	require.True(t, sameSelector(selectorParts(compile(name, job, zone)), compile(zone, name, job)))
	for _, other := range [][]compiledMatcher{
		compile(name, matcher(1, "job", "api")),
		compile(name, matcher(0, "api", "job")),
		compile(name, job, job),
	} {
		require.NotEqual(t, selectorID(compile(name, job)), selectorID(other), "%v", other)
		require.False(t, sameSelector(selectorParts(compile(name, job)), other), "%v", other)
	}
}

// A selector whose id another kept selector has gets none of what that one matched.
func TestSelectorCacheTellsApartSelectorsOfTheSameID(t *testing.T) {
	compile := func(matchers ...LabelMatcher) []compiledMatcher {
		compiled, err := compileMatchers(matchers)
		require.NoError(t, err)
		return compiled
	}
	var cache selectorCache
	first := compile(matcher(0, "__name__", "metric"), matcher(0, "job", "api"))
	second := compile(matcher(0, "__name__", "metric"), matcher(0, "job", "db"))
	kept := cache.get(42, first, 1)
	kept.keep(0, &cachedShard{group: 1, version: 1})
	require.Same(t, kept, cache.get(42, first, 1))
	other := cache.get(42, second, 1)
	require.NotSame(t, kept, other)
	require.Nil(t, other.shards[0].Load())
	require.Same(t, kept, cache.get(42, first, 1), "the kept one stays")
}

// The shards of a query keep their own series of a selector, which together are the unsharded query's, as they were
// kept and once series are added.
func TestEngineShardsOfASelectorKeepTheirOwnSeries(t *testing.T) {
	ctx := context.Background()
	engine, err := OpenEngine(t.TempDir(), "tenant", EngineOptions{Shards: 4, SecondaryHashFunction: secondaryHash})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	add := func(from, to int) {
		app := engine.Appender(ctx)
		for n := from; n < to; n++ {
			_, err := app.Append(0, promlabels.FromStrings("__name__", "metric", "job", fmt.Sprintf("job-%d", n%5), "pod", fmt.Sprintf("pod-%d", n)), 0, 1000, 1, nil, nil, storage.AppendV2Options{})
			require.NoError(t, err)
		}
		require.NoError(t, app.Commit())
	}
	selectSeries := func(index, count uint64, matchers ...*promlabels.Matcher) []string {
		q, err := engine.ChunkQuerier(0, 2000)
		require.NoError(t, err)
		defer func() { require.NoError(t, q.Close()) }()
		set := q.Select(ctx, true, &storage.SelectHints{Start: 0, End: 2000, ShardIndex: index, ShardCount: count}, matchers...)
		var got []string
		for set.Next() {
			got = append(got, set.At().Labels().String())
		}
		require.NoError(t, set.Err())
		return got
	}
	name := promlabels.MustNewMatcher(promlabels.MatchEqual, "__name__", "metric")
	job := promlabels.MustNewMatcher(promlabels.MatchEqual, "job", "job-3")
	add(0, 8000)
	for round := range 3 {
		if round == 2 {
			add(8000, 9000)
		}
		for _, matchers := range [][]*promlabels.Matcher{{name}, {name, job}} {
			expected := selectSeries(0, 0, matchers...)
			for _, count := range []uint64{4, 16} {
				var union []string
				for index := range count {
					union = append(union, selectSeries(index, count, matchers...)...)
				}
				slices.Sort(union)
				require.Equal(t, expected, union, "round %d, %d shards of %v", round, count, matchers)
			}
		}
	}
}

// A kept selector of a name whose group gained and lost series since finds the series it had that are still there and
// the ones that came, as finding them again from the postings does.
func TestEngineKeptSelectorFollowsItsGroup(t *testing.T) {
	ctx := context.Background()
	engine, err := OpenEngine(t.TempDir(), "tenant", EngineOptions{Shards: 4, SecondaryHashFunction: secondaryHash})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	lset := func(n int) promlabels.Labels {
		return promlabels.FromStrings("__name__", "metric", "job", fmt.Sprintf("job-%d", n%5), "pod", fmt.Sprintf("pod-%d", n))
	}
	refs := map[int]storage.SeriesRef{}
	add := func(from, to int) {
		app := engine.Appender(ctx)
		for n := from; n < to; n++ {
			refs[n], err = app.Append(0, lset(n), 0, 1000, 1, nil, nil, storage.AppendV2Options{})
			require.NoError(t, err)
		}
		require.NoError(t, app.Commit())
	}
	selectSeries := func(index, count uint64, matchers ...*promlabels.Matcher) []string {
		q, err := engine.ChunkQuerier(0, 2000)
		require.NoError(t, err)
		defer func() { require.NoError(t, q.Close()) }()
		set := q.Select(ctx, true, &storage.SelectHints{Start: 0, End: 2000, ShardIndex: index, ShardCount: count}, matchers...)
		var got []string
		for set.Next() {
			got = append(got, set.At().Labels().String())
		}
		require.NoError(t, set.Err())
		return got
	}
	expected := func(to int, matches func(n int) bool) []string {
		var want []string
		for n := range to {
			if matches(n) {
				want = append(want, lset(n).String())
			}
		}
		slices.Sort(want)
		return want
	}
	name := promlabels.MustNewMatcher(promlabels.MatchEqual, "__name__", "metric")
	job := promlabels.MustNewMatcher(promlabels.MatchEqual, "job", "job-3")
	pods := promlabels.MustNewMatcher(promlabels.MatchRegexp, "pod", "pod-1.*")
	for _, tc := range []struct {
		matchers []*promlabels.Matcher
		matches  func(n int) bool
	}{
		{[]*promlabels.Matcher{name, job}, func(n int) bool { return n%5 == 3 }},
		{[]*promlabels.Matcher{name, job, pods}, func(n int) bool { return n%5 == 3 && strings.HasPrefix(fmt.Sprint(n), "1") }},
	} {
		check := func(to int) {
			require.Equal(t, expected(to, tc.matches), selectSeries(0, 0, tc.matchers...), "%v", tc.matchers)
			var union []string
			for index := range uint64(4) {
				union = append(union, selectSeries(index, 4, tc.matchers...)...)
			}
			slices.Sort(union)
			require.Equal(t, expected(to, tc.matches), union, "4 shards of %v", tc.matchers)
		}
		engine.selectors = selectorCache{}
		add(0, 400)
		check(400)
		// Series that come after what was kept.
		add(400, 500)
		check(500)
		// Series that leave the head for a cold block, which the selects still find, once each.
		var leaving []storage.SeriesRef
		for n := 100; n < 300; n += 2 {
			leaving = append(leaving, refs[n])
		}
		require.NoError(t, engine.CompactSelectedSeries(leaving))
		check(500)
		add(500, 520)
		check(520)
		require.NoError(t, engine.Close())
		engine, err = OpenEngine(t.TempDir(), "tenant", EngineOptions{Shards: 4, SecondaryHashFunction: secondaryHash})
		require.NoError(t, err)
		refs = map[int]storage.SeriesRef{}
	}
}

// A regex of more names than are looked up every time finds what it kept of their groups, and the groups of the names
// that came since.
func TestEngineNameRegexFindsTheNamesThatCameSince(t *testing.T) {
	ctx := context.Background()
	engine, err := OpenEngine(t.TempDir(), "tenant", EngineOptions{Shards: 2, SecondaryHashFunction: secondaryHash})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	add := func(names ...string) {
		app := engine.Appender(ctx)
		for _, name := range names {
			for pod := range 10 {
				_, err := app.Append(0, promlabels.FromStrings("__name__", name, "pod", fmt.Sprintf("pod-%d", pod)), 0, 1000, 1, nil, nil, storage.AppendV2Options{})
				require.NoError(t, err)
			}
		}
		require.NoError(t, app.Commit())
	}
	count := func(matchers ...*promlabels.Matcher) int {
		q, err := engine.ChunkQuerier(0, 2000)
		require.NoError(t, err)
		defer func() { require.NoError(t, q.Close()) }()
		set := q.Select(ctx, false, nil, matchers...)
		n := 0
		for set.Next() {
			n++
		}
		require.NoError(t, set.Err())
		return n
	}
	names := promlabels.MustNewMatcher(promlabels.MatchRegexp, "__name__", "m1|m2|m3|m4|m5|m7")
	pod := promlabels.MustNewMatcher(promlabels.MatchRegexp, "pod", "pod-[0-4]")
	add("m0", "m1", "m2", "m3", "m6")
	for range 2 {
		require.Equal(t, 30, count(names))
		require.Equal(t, 15, count(names, pod))
	}
	add("m7", "m8")
	require.Equal(t, 40, count(names))
	require.Equal(t, 20, count(names, pod))
}

func generalSelectorFixture(t testing.TB) (*seriesByName, *cachedSelector, []compiledMatcher) {
	t.Helper()
	index := newSeriesByName()
	ms, err := compileMatchers([]LabelMatcher{matcher(0, "job", "api")})
	require.NoError(t, err)
	var cache selectorCache
	sel := cache.get(selectorID(ms), ms, 1)
	addSelectorSeries(t, index, "api")
	sel.keep(0, &cachedShard{owner: index, epoch: index.idEpoch, ids: []uint32{0}, upto: 1})
	return index, sel, ms
}

func TestGeneralSelectorSkipsOnlyNonmatches(t *testing.T) {
	index, sel, ms := generalSelectorFixture(t)
	addSelectorSeries(t, index, "db")
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			count := 0
			index.matchingGeneral(sel, 0, nil, ms, func(*seriesEntry) bool { count++; return true })
			if count != 1 {
				t.Errorf("got %d matches, want 1", count)
			}
		})
	}
	wg.Wait()
	require.Equal(t, uint32(2), sel.shards[0].Load().checked.Load())

	addSelectorSeries(t, index, "db")
	addSelectorSeries(t, index, "api")
	index.matchingGeneral(sel, 0, nil, ms, func(*seriesEntry) bool { return false })
	require.Equal(t, uint32(2), sel.shards[0].Load().checked.Load())

	// The new match belongs to another query shard, which shares this cache.
	other := []compiledMatcher{{kind: kindShard, shardCount: 2, shardIndex: 1}}
	index.matchingGeneral(sel, 0, other, ms, func(*seriesEntry) bool { t.Fatal("unexpected match"); return false })
	var ids []uint32
	index.matchingGeneral(sel, 0, nil, ms, func(e *seriesEntry) bool {
		ids = append(ids, e.id)
		return true
	})
	require.Equal(t, []uint32{0, 3}, ids)

	// The first miss still counts towards the refresh threshold.
	for range 13 {
		addSelectorSeries(t, index, "db")
	}
	index.matchingGeneral(sel, 0, nil, ms, func(*seriesEntry) bool { return true })
	require.Equal(t, ids, sel.shards[0].Load().ids)
}

func BenchmarkGeneralSelectorTail(b *testing.B) {
	for _, tc := range []struct {
		name  string
		tail  int
		match bool
	}{
		{"unchanged", 0, false},
		{"one-miss", 1, false},
		{"many-misses", 15, false},
		{"new-match", 15, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			index, sel, ms := generalSelectorFixture(b)
			want := 1
			for i := range tc.tail {
				job := "db"
				if tc.match && i == 0 {
					job = "api"
					want++
				}
				addSelectorSeries(b, index, job)
			}
			b.ReportAllocs()
			for b.Loop() {
				got := 0
				index.matchingGeneral(sel, 0, nil, ms, func(*seriesEntry) bool { got++; return true })
				if got != want {
					b.Fatalf("got %d matches, want %d", got, want)
				}
			}
		})
	}
}

func addSelectorSeries(t testing.TB, index *seriesByName, job string) {
	t.Helper()
	stored := labels.FromSorted([][2]string{{"__name__", "up"}, {"job", job}, {"pod", fmt.Sprint(len(index.refs))}})
	require.True(t, index.insert(labels.StableHash(stored), stored, Series{}))
}
