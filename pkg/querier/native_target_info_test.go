// SPDX-License-Identifier: AGPL-3.0-only

package querier

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/util/annotations"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/grafana/mimir/pkg/distributor"
	ingester_client "github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/mimirpb"
	querierapi "github.com/grafana/mimir/pkg/querier/api"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/storage/series"
	"github.com/grafana/mimir/pkg/storage/seriesstore/store"
	"github.com/grafana/mimir/pkg/util/limiter"
	"github.com/grafana/mimir/pkg/util/validation"
)

func TestSelectsMetricName(t *testing.T) {
	name := func(t labels.MatchType, v string) *labels.Matcher {
		return labels.MustNewMatcher(t, labels.MetricName, v)
	}
	job := labels.MustNewMatcher(labels.MatchEqual, "job", "api")
	for desc, tc := range map[string]struct {
		matchers         []*labels.Matcher
		wantSelects      bool
		wantOnlySelected bool
	}{
		"target_info":                          {matchers: []*labels.Matcher{name(labels.MatchEqual, "target_info"), job}, wantSelects: true, wantOnlySelected: true},
		"every info metric":                    {matchers: []*labels.Matcher{name(labels.MatchRegexp, ".+_info"), job}, wantSelects: true},
		"another info metric":                  {matchers: []*labels.Matcher{name(labels.MatchEqual, "build_info"), job}},
		"any name, which target_info is among": {matchers: []*labels.Matcher{job}, wantSelects: true},
	} {
		t.Run(desc, func(t *testing.T) {
			selects, only := selectsMetricName(tc.matchers, "target_info")
			require.Equal(t, tc.wantSelects, selects)
			require.Equal(t, tc.wantOnlySelected, only)
		})
	}
}

// A version's synthesized samples are at its start, every interval after it, and at its end, as the OTLP conversion
// writes them over a request's samples, within the select's range.
func TestAppendTargetInfoSamples(t *testing.T) {
	times := func(samples []model.SamplePair) []int64 {
		out := make([]int64, 0, len(samples))
		for _, s := range samples {
			out = append(out, int64(s.Timestamp))
		}
		return out
	}
	require.Equal(t, []int64{0, 300, 600, 900, 1000}, times(appendTargetInfoSamples(nil, 0, 1000, 0, 2000, 300)))
	// The range clips the version: no sample before its start, and none after its end.
	require.Equal(t, []int64{600, 900}, times(appendTargetInfoSamples(nil, 0, 1000, 450, 950, 300)))
	// A version that ends where it starts has the one sample.
	require.Equal(t, []int64{500}, times(appendTargetInfoSamples(nil, 500, 500, 0, 2000, 300)))
}

// A version's resource key shares one conversion to labels between the versions of a resource, so equal attributes
// must give equal keys, whatever order the maps iterate in, and different ones different keys: an attribute that moves
// between identifying and descriptive changes the labels the conversion writes, and names and values that concatenate
// to the same bytes are still different attributes.
func TestAppendResourceKey(t *testing.T) {
	key := func(identifying, descriptive map[string]string) string {
		b, _ := appendResourceKey(nil, ingester_client.NativeResourceVersion{Identifying: identifying, Descriptive: descriptive}, nil)
		return string(b)
	}
	identifying := map[string]string{"service.name": "api", "service.instance.id": "a"}
	descriptive := map[string]string{"host.name": "node-1", "os.type": "linux"}

	t.Run("equal attributes", func(t *testing.T) {
		// Maps of their own, as two series' answers decode them.
		require.Equal(t, key(identifying, descriptive), key(maps.Clone(identifying), maps.Clone(descriptive)))
	})
	t.Run("an attribute that moved", func(t *testing.T) {
		moved := maps.Clone(descriptive)
		moved["service.instance.id"] = "a"
		require.NotEqual(t, key(identifying, descriptive), key(map[string]string{"service.name": "api"}, moved))
	})
	t.Run("a boundary that moved", func(t *testing.T) {
		require.NotEqual(t, key(identifying, map[string]string{"ab": "c"}), key(identifying, map[string]string{"a": "bc"}))
	})
}

// fakeNativeLookups answers NativeResources with resources, or err.
type fakeNativeLookups struct {
	resources distributor.NativeResourcesResult
	err       error
	// The lookups by series' answer and error, and how many times its release was called.
	seriesResources distributor.NativeResourcesResult
	seriesErr       error
	released        int
	// Whether each lookup by series was by reference.
	byReference []bool
}

func (f *fakeNativeLookups) NativeMetricMetadata(context.Context, [][]*labels.Matcher, int) (distributor.NativeMetricMetadataResult, error) {
	return distributor.NativeMetricMetadataResult{}, nil
}

func (f *fakeNativeLookups) NativeResources(context.Context, [][]*labels.Matcher, int64, int64, int, bool) (distributor.NativeResourcesResult, error) {
	return f.resources, f.err
}

func (f *fakeNativeLookups) NativeSeriesResources(_ context.Context, _ [][]*labels.Matcher, _, _ int64, byReference bool) (distributor.NativeResourcesResult, func(), error) {
	f.byReference = append(f.byReference, byReference)
	if f.seriesErr != nil {
		return distributor.NativeResourcesResult{}, nil, f.seriesErr
	}
	return f.seriesResources, func() { f.released++ }, nil
}

// storedQueryable is storage with the series, which records the matchers of each select.
type storedQueryable struct {
	series   []storage.Series
	selected [][]*labels.Matcher
}

func (s *storedQueryable) Querier(int64, int64) (storage.Querier, error) {
	return &storedQuerier{s}, nil
}

type storedQuerier struct {
	*storedQueryable
}

func (q *storedQuerier) Select(_ context.Context, _ bool, _ *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	q.selected = append(q.selected, matchers)
	var out []storage.Series
	for _, s := range q.series {
		if matchesAll(matchers, s.Labels()) {
			out = append(out, s)
		}
	}
	return series.NewConcreteSeriesSetFromUnsortedSeries(out)
}

func (q *storedQuerier) LabelValues(context.Context, string, *storage.LabelHints, ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}

func (q *storedQuerier) LabelNames(context.Context, *storage.LabelHints, ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}

func (q *storedQuerier) Close() error { return nil }

func samplesOf(t *testing.T, set storage.SeriesSet) map[string][]int64 {
	out := map[string][]int64{}
	for set.Next() {
		s := set.At()
		var times []int64
		it := s.Iterator(nil)
		for vt := it.Next(); vt != chunkenc.ValNone; vt = it.Next() {
			ts, _ := it.At()
			times = append(times, ts)
		}
		out[s.Labels().String()] = times
	}
	require.NoError(t, set.Err())
	return out
}

func TestNativeTargetInfoQuerier_Select(t *testing.T) {
	limits := validation.Limits{}
	limits.NativeResourcesEnabled = true
	overrides := validation.NewOverrides(limits, nil)
	targetInfo := labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "target_info")
	job := labels.MustNewMatcher(labels.MatchEqual, "job", "api")
	nativeLabels := labels.FromStrings("__name__", "target_info", "host_name", "node-2", "instance", "a", "job", "api")
	storedLabels := labels.FromStrings("__name__", "target_info", "host_name", "node-1", "instance", "a", "job", "api")
	stored := []storage.Series{
		series.NewConcreteSeries(storedLabels, []model.SamplePair{{Timestamp: 100_000, Value: 1}, {Timestamp: 400_000, Value: 1}}, nil),
		series.NewConcreteSeries(labels.FromStrings("__name__", "build_info", "instance", "a", "job", "api", "version", "1"), []model.SamplePair{{Timestamp: 100_000, Value: 1}}, nil),
	}
	resources := distributor.NativeResourcesResult{
		// The native resources cover from 300s on: the stored target_info is in force before.
		CoverageStart: 300_000,
		Series: []ingester_client.NativeResourcesSeries{{
			Labels: []mimirpb.LabelAdapter{{Name: "instance", Value: "a"}, {Name: "job", Value: "api"}},
			Versions: []ingester_client.NativeResourceVersion{
				{MinTimeMs: 0, MaxTimeMs: 299_999, Identifying: map[string]string{"service.name": "api", "service.instance.id": "a"}, Descriptive: map[string]string{"host.name": "node-1"}},
				{MinTimeMs: 300_000, MaxTimeMs: 600_000, Identifying: map[string]string{"service.name": "api", "service.instance.id": "a"}, Descriptive: map[string]string{"host.name": "node-2"}},
			},
		}},
	}
	hints := &storage.SelectHints{Start: 0, End: 900_000}
	selectWith := func(t *testing.T, ctx context.Context, lookups *fakeNativeLookups, matchers ...*labels.Matcher) (map[string][]int64, *storedQueryable, *NativeTargetInfoMetrics) {
		next := &storedQueryable{series: stored}
		metrics := NewNativeTargetInfoMetrics(prometheus.NewRegistry())
		q, err := NewNativeTargetInfoQueryable(next, lookups, overrides, 5*time.Minute, metrics, NewNativeResourceLabelsCache(0, nil)).Querier(hints.Start, hints.End)
		require.NoError(t, err)
		return samplesOf(t, q.Select(ctx, true, hints, matchers...)), next, metrics
	}
	ctx := user.InjectOrgID(context.Background(), "tenant")

	t.Run("target_info, stitched at the cutover", func(t *testing.T) {
		queryStats, ctx := stats.ContextWithEmptyStats(ctx)
		got, next, metrics := selectWith(t, ctx, &fakeNativeLookups{resources: resources}, targetInfo, job)
		// The stored series' samples before the cutover, then the native series' from it, at every 150s, its version's
		// half of the lookback delta, and at its end.
		require.Equal(t, map[string][]int64{
			storedLabels.String(): {100_000},
			nativeLabels.String(): {300_000, 450_000, 600_000},
		}, got)
		require.Len(t, next.selected, 1, "only the stored target_info before the cutover")
		require.Equal(t, 1.0, testutil.ToFloat64(metrics.lookups))
		require.Zero(t, queryStats.LoadNativeTargetInfoFallbacks())
	})

	t.Run("every info metric", func(t *testing.T) {
		got, next, _ := selectWith(t, ctx, &fakeNativeLookups{resources: resources}, labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, ".+_info"), job)
		require.Contains(t, got, `{__name__="build_info", instance="a", job="api", version="1"}`)
		require.Equal(t, []int64{300_000, 450_000, 600_000}, got[nativeLabels.String()])
		// The other info metrics' select leaves target_info out, which comes natively.
		require.Len(t, next.selected, 2)
		require.Contains(t, next.selected[1], labels.MustNewMatcher(labels.MatchNotEqual, labels.MetricName, "target_info"))
	})

	t.Run("the join, as the request asks", func(t *testing.T) {
		got, next, metrics := selectWith(t, querierapi.ContextWithNativeTargetInfo(ctx, false), &fakeNativeLookups{resources: resources}, targetInfo, job)
		require.Equal(t, map[string][]int64{storedLabels.String(): {100_000, 400_000}}, got)
		require.Equal(t, [][]*labels.Matcher{{targetInfo, job}}, next.selected)
		require.Zero(t, testutil.ToFloat64(metrics.lookups))
	})

	// Each reason to fall back answers with the stored target_info, and is counted, in the querier's metrics and in
	// the query's stats, which tell its caller the answer is the join's.
	for reason, tc := range map[string]struct {
		lookups  *fakeNativeLookups
		matchers []*labels.Matcher
	}{
		nativeTargetInfoFallbackDisabled:  {lookups: &fakeNativeLookups{err: ingester_client.ErrNativeMetadataDisabled}, matchers: []*labels.Matcher{targetInfo, job}},
		nativeTargetInfoFallbackCap:       {lookups: &fakeNativeLookups{err: ingester_client.NativeLookupTooManySeriesError(10)}, matchers: []*labels.Matcher{targetInfo, job}},
		nativeTargetInfoFallbackLimited:   {lookups: &fakeNativeLookups{resources: distributor.NativeResourcesResult{Limited: true}}, matchers: []*labels.Matcher{targetInfo, job}},
		nativeTargetInfoFallbackUnbounded: {lookups: &fakeNativeLookups{resources: resources}, matchers: []*labels.Matcher{targetInfo, labels.MustNewMatcher(labels.MatchRegexp, "job", ".*")}},
	} {
		t.Run("falls back: "+reason, func(t *testing.T) {
			queryStats, ctx := stats.ContextWithEmptyStats(ctx)
			got, _, metrics := selectWith(t, ctx, tc.lookups, tc.matchers...)
			require.Equal(t, map[string][]int64{storedLabels.String(): {100_000, 400_000}}, got)
			require.Equal(t, 1.0, testutil.ToFloat64(metrics.fallbacks.WithLabelValues(reason)))
			require.Equal(t, uint64(1), queryStats.LoadNativeTargetInfoFallbacks())
		})
	}
}

// info()'s own mode, as the querier offers it: the decision follows Select's gate and the tenant's switch; a select in
// own mode is the stored series' only; and the lookup by series answers each series' versions as the target_info
// labels the OTLP conversion writes for them, or falls back, counted as Select's fallbacks are.
func TestNativeTargetInfoQuerier_OwnMode(t *testing.T) {
	targetInfo := labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "target_info")
	job := labels.MustNewMatcher(labels.MatchEqual, "job", "api")
	storedLabels := labels.FromStrings("__name__", "target_info", "host_name", "node-1", "instance", "a", "job", "api")
	stored := []storage.Series{series.NewConcreteSeries(storedLabels, []model.SamplePair{{Timestamp: 100_000, Value: 1}, {Timestamp: 400_000, Value: 1}}, nil)}
	hints := &storage.SelectHints{Start: 0, End: 900_000}
	querierWith := func(t *testing.T, ownResources, nativeResources bool, lookups *fakeNativeLookups) (querierapi.NativeInfoResources, storage.Querier, *storedQueryable, *NativeTargetInfoMetrics) {
		limits := validation.Limits{}
		limits.NativeResourcesEnabled = nativeResources
		limits.NativeInfoOwnResourcesEnabled = ownResources
		next := &storedQueryable{series: stored}
		metrics := NewNativeTargetInfoMetrics(prometheus.NewRegistry())
		q, err := NewNativeTargetInfoQueryable(next, lookups, validation.NewOverrides(limits, nil), 5*time.Minute, metrics, NewNativeResourceLabelsCache(0, nil)).Querier(hints.Start, hints.End)
		require.NoError(t, err)
		own, ok := q.(querierapi.NativeInfoResources)
		require.True(t, ok, "info() finds own mode through the querier of its info series")
		return own, q, next, metrics
	}
	ctx := user.InjectOrgID(context.Background(), "tenant")
	native, join := true, false

	t.Run("the decision", func(t *testing.T) {
		for name, tc := range map[string]struct {
			ownResources, nativeResources bool
			// The request's choice of native target_info or the join, if any.
			requested *bool
			want      bool
		}{
			"native by the tenant's native resources": {ownResources: true, nativeResources: true, want: true},
			"native by the request":                   {ownResources: true, requested: &native, want: true},
			"the join by the request":                 {ownResources: true, nativeResources: true, requested: &join},
			"without native resources":                {ownResources: true},
			"the switch off":                          {nativeResources: true},
		} {
			t.Run(name, func(t *testing.T) {
				own, _, _, _ := querierWith(t, tc.ownResources, tc.nativeResources, &fakeNativeLookups{})
				ctx := ctx
				if tc.requested != nil {
					ctx = querierapi.ContextWithNativeTargetInfo(ctx, *tc.requested)
				}
				require.Equal(t, tc.want, own.NativeInfoOwnMode(ctx))
			})
		}
	})

	t.Run("a select in own mode is the stored series'", func(t *testing.T) {
		// A lookup by target would fail the select.
		_, q, next, metrics := querierWith(t, true, true, &fakeNativeLookups{err: errors.New("no lookup by target in own mode")})
		got := samplesOf(t, q.Select(querierapi.ContextWithNativeInfoOwnMode(ctx), true, hints, targetInfo, job))
		require.Equal(t, map[string][]int64{storedLabels.String(): {100_000, 400_000}}, got)
		require.Equal(t, [][]*labels.Matcher{{targetInfo, job}}, next.selected)
		require.Zero(t, testutil.ToFloat64(metrics.lookups))
	})

	t.Run("the lookup by series", func(t *testing.T) {
		identifying := map[string]string{"service.name": "api", "service.instance.id": "a"}
		seriesLabels := []mimirpb.LabelAdapter{{Name: "__name__", Value: "up"}, {Name: "instance", Value: "a"}, {Name: "job", Value: "api"}}
		lookups := &fakeNativeLookups{seriesResources: distributor.NativeResourcesResult{
			CoverageStart: 300_000,
			Series: []ingester_client.NativeResourcesSeries{{
				Labels: seriesLabels,
				Versions: []ingester_client.NativeResourceVersion{
					{MinTimeMs: 300_000, MaxTimeMs: 599_999, Identifying: identifying, Descriptive: map[string]string{"host.name": "node-1"}},
					// Only identifying attributes: the conversion writes no target_info for it.
					{MinTimeMs: 600_000, MaxTimeMs: 900_000, Identifying: identifying},
				},
			}},
		}}
		own, _, _, metrics := querierWith(t, true, true, lookups)
		resources, ok, err := own.NativeSeriesResources(ctx, hints, job)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, int64(300_000), resources.CoverageStart)
		require.Equal(t, []querierapi.NativeSeriesResource{{
			Labels: mimirpb.FromLabelAdaptersToLabels(seriesLabels),
			Versions: []querierapi.NativeSeriesResourceVersion{
				{MinTime: 300_000, MaxTime: 599_999, Labels: storedLabels},
				{MinTime: 600_000, MaxTime: 900_000, Labels: labels.EmptyLabels()},
			},
		}}, resources.Series)
		require.Equal(t, 1.0, testutil.ToFloat64(metrics.lookups))
		resources.Release()
		require.Equal(t, 1, lookups.released, "the release is the distributor's")
	})

	t.Run("a lookup the ingesters refuse falls back", func(t *testing.T) {
		for reason, err := range map[string]error{
			nativeTargetInfoFallbackDisabled: ingester_client.ErrNativeMetadataDisabled,
			nativeTargetInfoFallbackCap:      ingester_client.NativeLookupTooManySeriesError(100),
		} {
			t.Run(reason, func(t *testing.T) {
				queryStats, ctx := stats.ContextWithEmptyStats(ctx)
				own, _, _, metrics := querierWith(t, true, true, &fakeNativeLookups{seriesErr: err})
				_, ok, err := own.NativeSeriesResources(ctx, hints, job)
				require.NoError(t, err)
				require.False(t, ok)
				require.Equal(t, 1.0, testutil.ToFloat64(metrics.fallbacks.WithLabelValues(reason)))
				require.Equal(t, uint64(1), queryStats.LoadNativeTargetInfoFallbacks())
			})
		}
	})
}

// With the tenant's switch, the lookup by series is by reference, and its versions resolve to the labels the inline
// answer's maps give: from the resources' values, which it fetches by their hashes and converts once, and then from the
// querier's cache, across lookups. A version without an identity, an unknown resource, has no labels, and a series one
// of whose values no ingester holds any more is left out, counted. The labels the lookup resolves count against the
// query's memory until its release. The cache keys a resource by the tenant's translation settings too, so that a change
// of them converts it again. A lookup an ingester answered by labels falls back.
func TestNativeTargetInfoQuerier_NativeSeriesResourcesByReference(t *testing.T) {
	attributes := []mimirpb.ResourceAttribute{{Key: "service.name", StringValue: "api"}, {Key: "service.instance.id", StringValue: "a"}, {Key: "host.name", StringValue: "node-1"}}
	identity, description := store.EncodeResourceAttributes(attributes, true), store.EncodeResourceAttributes(attributes, false)
	identityHash, descriptionHash := store.HashResourceValue(store.ResourceIdentity, identity), store.HashResourceValue(store.ResourceDescription, description)
	reclaimedHash := store.HashResourceValue(store.ResourceDescription, []byte("reclaimed"))
	var fetches []distributor.NativeResourceValues // what each fetch asked for
	result := distributor.NativeResourcesResult{
		CoverageStart: 300_000,
		Series: []ingester_client.NativeResourcesSeries{
			{LabelsHash: 1, LabelsHashWithoutName: 11, Versions: []ingester_client.NativeResourceVersion{
				{MinTimeMs: 300_000, MaxTimeMs: 599_999, Identity: identityHash.Bytes(), Description: descriptionHash.Bytes()},
				// No description: only identifying attributes, for which the conversion writes no target_info.
				{MinTimeMs: 600_000, MaxTimeMs: 900_000, Identity: identityHash.Bytes()},
			}},
			{LabelsHash: 2, LabelsHashWithoutName: 22, Versions: []ingester_client.NativeResourceVersion{{MinTimeMs: 300_000, MaxTimeMs: 900_000}}},
			{LabelsHash: 3, LabelsHashWithoutName: 33, Versions: []ingester_client.NativeResourceVersion{{MinTimeMs: 300_000, MaxTimeMs: 900_000, Identity: identityHash.Bytes(), Description: reclaimedHash.Bytes()}}},
		},
		Fetch: func(_ context.Context, identities, descriptions [][]byte) (distributor.NativeResourceValues, error) {
			asked := distributor.NativeResourceValues{Identities: map[string][]byte{}, Descriptions: map[string][]byte{}}
			for _, h := range identities {
				asked.Identities[string(h)] = nil
			}
			for _, h := range descriptions {
				asked.Descriptions[string(h)] = nil
			}
			fetches = append(fetches, asked)
			return distributor.NativeResourceValues{
				Identities:   map[string][]byte{string(identityHash.Bytes()): identity},
				Descriptions: map[string][]byte{string(descriptionHash.Bytes()): description},
			}, nil
		},
	}
	cache := NewNativeResourceLabelsCache(1<<20, nil)
	querierWith := func(t *testing.T, keepIdentifying bool, lookups *fakeNativeLookups) (querierapi.NativeInfoResources, *NativeTargetInfoMetrics) {
		limits := validation.Limits{}
		limits.NativeResourcesEnabled = true
		limits.NativeInfoOwnResourcesEnabled = true
		limits.NativeResourcesLookupByReference = true
		limits.OTelKeepIdentifyingResourceAttributes = keepIdentifying
		metrics := NewNativeTargetInfoMetrics(prometheus.NewRegistry())
		q, err := NewNativeTargetInfoQueryable(&storedQueryable{}, lookups, validation.NewOverrides(limits, nil), 5*time.Minute, metrics, cache).Querier(0, 900_000)
		require.NoError(t, err)
		return q.(querierapi.NativeInfoResources), metrics
	}
	tracker := limiter.NewMemoryConsumptionTracker(t.Context(), 0, nil, "")
	ctx := limiter.AddMemoryTrackerToContext(user.InjectOrgID(t.Context(), "tenant"), tracker)
	hints := &storage.SelectHints{Start: 0, End: 900_000}
	job := labels.MustNewMatcher(labels.MatchEqual, "job", "api")
	described := labels.FromStrings("__name__", "target_info", "host_name", "node-1", "instance", "a", "job", "api")

	lookups := &fakeNativeLookups{seriesResources: result}
	own, metrics := querierWith(t, false, lookups)
	resources, ok, err := own.NativeSeriesResources(ctx, hints, job)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, []bool{true}, lookups.byReference)
	require.True(t, resources.ByReference)
	// Each version of a known resource carries its key, for info()'s own mode to share signatures by.
	identityKey := querierapi.NativeResourceKey{Identity: [2]uint64{identityHash.Hi, identityHash.Lo}, HasIdentity: true}
	describedKey := identityKey
	describedKey.Description, describedKey.HasDescription = [2]uint64{descriptionHash.Hi, descriptionHash.Lo}, true
	require.Equal(t, []querierapi.NativeSeriesResource{
		{LabelsHash: 1, LabelsHashWithoutName: 11, Versions: []querierapi.NativeSeriesResourceVersion{
			{MinTime: 300_000, MaxTime: 599_999, Labels: described, Key: describedKey},
			{MinTime: 600_000, MaxTime: 900_000, Labels: labels.EmptyLabels(), Key: identityKey},
		}},
		{LabelsHash: 2, LabelsHashWithoutName: 22, Versions: []querierapi.NativeSeriesResourceVersion{{MinTime: 300_000, MaxTime: 900_000, Labels: labels.EmptyLabels()}}},
	}, resources.Series, "series 3, whose description is reclaimed, is left out")
	require.Equal(t, 1.0, testutil.ToFloat64(metrics.unresolvedSeries))
	require.Len(t, fetches, 1)
	require.Equal(t, map[string][]byte{string(identityHash.Bytes()): nil}, fetches[0].Identities, "each value once")
	require.Equal(t, map[string][]byte{string(descriptionHash.Bytes()): nil, string(reclaimedHash.Bytes()): nil}, fetches[0].Descriptions)
	require.Equal(t, uint64(described.ByteSize()), tracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.NativeLookupResponses), "each distinct label set once")
	resources.Release()
	resources.Release()
	require.Zero(t, tracker.CurrentEstimatedMemoryConsumptionBytes())
	require.Equal(t, 1, lookups.released)

	// The next lookup takes the resources it resolved from the cache, and fetches only the one it couldn't.
	_, ok, err = own.NativeSeriesResources(ctx, hints, job)
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, fetches, 2)
	require.Equal(t, map[string][]byte{string(reclaimedHash.Bytes()): nil}, fetches[1].Descriptions)

	// Keeping identifying attributes gives other labels, so the same values convert again.
	own, _ = querierWith(t, true, &fakeNativeLookups{seriesResources: result})
	resources, ok, err = own.NativeSeriesResources(ctx, hints, job)
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, fetches, 3)
	require.NotEqual(t, described, resources.Series[0].Versions[0].Labels)
	require.Equal(t, "api", resources.Series[0].Versions[0].Labels.Get("service_name"))

	inline := result
	inline.Inline = true
	queryStats, ctx := stats.ContextWithEmptyStats(ctx)
	lookups = &fakeNativeLookups{seriesResources: inline}
	own, metrics = querierWith(t, false, lookups)
	_, ok, err = own.NativeSeriesResources(ctx, hints, job)
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, 1.0, testutil.ToFloat64(metrics.fallbacks.WithLabelValues(nativeTargetInfoFallbackInline)))
	require.Equal(t, uint64(1), queryStats.LoadNativeTargetInfoFallbacks())
	require.Equal(t, 1, lookups.released)
}

// Lookups by reference share the querier's cache, as a query's shards on one querier do: concurrent lookups of the same
// resource fetch its values once, whichever order they claim, wait and read the cache in. A lookup cancelled during its
// fetch gives back its answers and its claim, so that the next lookup fetches the resource rather than wait for it.
func TestNativeTargetInfoQuerier_NativeSeriesResourcesByReferenceFetch(t *testing.T) {
	attributes := []mimirpb.ResourceAttribute{{Key: "service.name", StringValue: "api"}, {Key: "service.instance.id", StringValue: "a"}, {Key: "host.name", StringValue: "node-1"}}
	identity, description := store.EncodeResourceAttributes(attributes, true), store.EncodeResourceAttributes(attributes, false)
	identityHash, descriptionHash := store.HashResourceValue(store.ResourceIdentity, identity), store.HashResourceValue(store.ResourceDescription, description)
	// fetch answers the resource's values, after before.
	result := func(fetches *atomic.Int64, before func(ctx context.Context) error) distributor.NativeResourcesResult {
		return distributor.NativeResourcesResult{
			Series: []ingester_client.NativeResourcesSeries{{LabelsHash: 1, Versions: []ingester_client.NativeResourceVersion{{MinTimeMs: 0, MaxTimeMs: 900_000, Identity: identityHash.Bytes(), Description: descriptionHash.Bytes()}}}},
			Fetch: func(ctx context.Context, _, _ [][]byte) (distributor.NativeResourceValues, error) {
				fetches.Add(1)
				if err := before(ctx); err != nil {
					return distributor.NativeResourceValues{}, err
				}
				return distributor.NativeResourceValues{
					Identities:   map[string][]byte{string(identityHash.Bytes()): identity},
					Descriptions: map[string][]byte{string(descriptionHash.Bytes()): description},
				}, nil
			},
		}
	}
	// The fake lookups record without a lock, so each lookup has its own, and shares only the cache.
	lookup := func(ctx context.Context, cache *NativeResourceLabelsCache, res distributor.NativeResourcesResult) (*fakeNativeLookups, querierapi.NativeSeriesResources, error) {
		limits := validation.Limits{}
		limits.NativeResourcesEnabled = true
		limits.NativeInfoOwnResourcesEnabled = true
		limits.NativeResourcesLookupByReference = true
		lookups := &fakeNativeLookups{seriesResources: res}
		q, err := NewNativeTargetInfoQueryable(&storedQueryable{}, lookups, validation.NewOverrides(limits, nil), 5*time.Minute, NewNativeTargetInfoMetrics(prometheus.NewRegistry()), cache).Querier(0, 900_000)
		require.NoError(t, err)
		resources, _, err := q.(querierapi.NativeInfoResources).NativeSeriesResources(user.InjectOrgID(ctx, "tenant"), &storage.SelectHints{Start: 0, End: 900_000}, labels.MustNewMatcher(labels.MatchEqual, "job", "api"))
		return lookups, resources, err
	}
	described := labels.FromStrings("__name__", "target_info", "host_name", "node-1", "instance", "a", "job", "api")

	t.Run("concurrent lookups fetch a resource once", func(t *testing.T) {
		cache := NewNativeResourceLabelsCache(1<<20, nil)
		var fetches atomic.Int64
		res := result(&fetches, func(context.Context) error { return nil })
		const lookups = 8
		var wg sync.WaitGroup
		got := make([]labels.Labels, lookups)
		for i := range lookups {
			wg.Go(func() {
				_, resources, err := lookup(t.Context(), cache, res)
				if assert.NoError(t, err) && assert.Len(t, resources.Series, 1) {
					got[i] = resources.Series[0].Versions[0].Labels
				}
			})
		}
		wg.Wait()
		require.Equal(t, int64(1), fetches.Load())
		for _, lbls := range got {
			require.Equal(t, described, lbls)
		}
	})

	t.Run("a lookup cancelled during its fetch gives back its answers and its claim", func(t *testing.T) {
		cache := NewNativeResourceLabelsCache(1<<20, nil)
		var fetches atomic.Int64
		ctx, cancel := context.WithCancel(t.Context())
		tracker := limiter.NewMemoryConsumptionTracker(ctx, 0, nil, "")
		cancelled, _, err := lookup(limiter.AddMemoryTrackerToContext(ctx, tracker), cache, result(&fetches, func(ctx context.Context) error {
			cancel()
			return ctx.Err()
		}))
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, cancelled.released)
		require.Zero(t, tracker.CurrentEstimatedMemoryConsumptionBytes())

		// Without the claim given back, this lookup would wait for the cancelled one until its own deadline.
		ctx, cancelNext := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancelNext()
		_, resources, err := lookup(ctx, cache, result(&fetches, func(context.Context) error { return nil }))
		require.NoError(t, err)
		require.Equal(t, int64(2), fetches.Load())
		require.Equal(t, described, resources.Series[0].Versions[0].Labels)
	})
}

// The cache holds converted labels by tenant, settings and hashes, the least recently used out past its bytes. A key
// one query has claimed makes the others wait for it, and then find its labels, or none if it couldn't convert them.
func TestNativeResourceLabelsCache(t *testing.T) {
	key := func(tenant string, n uint64) nativeResourceLabelsKey {
		return nativeResourceLabelsKey{tenant: tenant, identity: store.ResourceHash{Lo: n}}
	}
	lbls := labels.FromStrings("__name__", "target_info", "job", "api")
	entryBytes := int64(lbls.ByteSize()) + int64(len("a")) + nativeResourceLabelsEntryOverhead
	cache := NewNativeResourceLabelsCache(2*entryBytes, nil)

	claimed, waits := cache.claim([]nativeResourceLabelsKey{key("a", 1), key("a", 2)})
	require.Len(t, claimed, 2)
	require.Empty(t, waits)
	again, waits := cache.claim([]nativeResourceLabelsKey{key("a", 1), key("b", 1)})
	require.Equal(t, []nativeResourceLabelsKey{key("b", 1)}, again, "another tenant's key is its own")
	require.Len(t, waits, 1)
	// Key 2 couldn't be converted, as when no ingester holds a value: it's released, and not held.
	cache.finish(claimed, map[nativeResourceLabelsKey]labels.Labels{key("a", 1): lbls})
	require.NoError(t, waitForNativeResourceLabels(t.Context(), waits))
	got, ok := cache.get(key("a", 1))
	require.True(t, ok)
	require.Equal(t, lbls, got)
	_, ok = cache.get(key("a", 2))
	require.False(t, ok)

	// A third entry evicts the least recently used: key b/1 is added after a/1, and a/1 was used since.
	cache.finish(again, map[nativeResourceLabelsKey]labels.Labels{key("b", 1): lbls})
	_, _ = cache.get(key("a", 1))
	claimed, _ = cache.claim([]nativeResourceLabelsKey{key("a", 3)})
	cache.finish(claimed, map[nativeResourceLabelsKey]labels.Labels{key("a", 3): lbls})
	_, ok = cache.get(key("b", 1))
	require.False(t, ok, "evicted")
	for _, k := range []nativeResourceLabelsKey{key("a", 1), key("a", 3)} {
		_, ok := cache.get(k)
		require.True(t, ok)
	}
	require.Equal(t, 1.0, testutil.ToFloat64(cache.evictions))
}

// The querier's conversion of a lookup by series as large as a query's over a cell's nodes: 26k inner series of 551
// nodes' resources, one version each. A node's series have equal versions, but each with maps of its own, as each
// ingester's answer decodes its own.
func BenchmarkNativeTargetInfoQuerier_NativeSeriesResources(b *testing.B) {
	const seriesCount, nodes = 26_000, 551
	result := distributor.NativeResourcesResult{Series: make([]ingester_client.NativeResourcesSeries, 0, seriesCount)}
	for n := range seriesCount {
		node := fmt.Sprintf("node-%03d", n%nodes)
		descriptive := map[string]string{}
		for a := range 16 {
			descriptive[fmt.Sprintf("k8s.attribute_%02d", a)] = fmt.Sprintf("value-%02d-of-%s", a, node)
		}
		result.Series = append(result.Series, ingester_client.NativeResourcesSeries{
			Labels: []mimirpb.LabelAdapter{{Name: "__name__", Value: "container_memory_working_set_bytes"}, {Name: "container", Value: fmt.Sprintf("container-%d", n)}, {Name: "instance", Value: node}, {Name: "job", Value: "cadvisor"}},
			Versions: []ingester_client.NativeResourceVersion{{
				MinTimeMs: 0, MaxTimeMs: 900_000,
				Identifying: map[string]string{"service.name": "cadvisor", "service.instance.id": node},
				Descriptive: descriptive,
			}},
		})
	}
	limits := validation.Limits{}
	limits.NativeResourcesEnabled = true
	limits.NativeInfoOwnResourcesEnabled = true
	q, err := NewNativeTargetInfoQueryable(&storedQueryable{}, &fakeNativeLookups{seriesResources: result}, validation.NewOverrides(limits, nil), 5*time.Minute, NewNativeTargetInfoMetrics(prometheus.NewRegistry()), NewNativeResourceLabelsCache(0, nil)).Querier(0, 900_000)
	require.NoError(b, err)
	own := q.(querierapi.NativeInfoResources)
	ctx := user.InjectOrgID(b.Context(), "tenant")
	hints := &storage.SelectHints{Start: 0, End: 900_000}
	job := labels.MustNewMatcher(labels.MatchEqual, "job", "cadvisor")
	for b.Loop() {
		resources, ok, err := own.NativeSeriesResources(ctx, hints, job)
		if err != nil || !ok || len(resources.Series) != seriesCount {
			b.Fatalf("got %d series, %v, %v", len(resources.Series), ok, err)
		}
	}
}
