// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"context"
	"errors"
	"io"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/go-kit/log/level"
	"github.com/prometheus/prometheus/model/labels"

	ingester_client "github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/util"
	"github.com/grafana/mimir/pkg/util/globalerror"
	"github.com/grafana/mimir/pkg/util/limiter"
	"github.com/grafana/mimir/pkg/util/spanlogger"
	"github.com/grafana/mimir/pkg/util/validation"
)

// NativeMetricMetadataResult is a lookup of native metric metadata, merged over the ingesters.
type NativeMetricMetadataResult struct {
	// The series, in label order.
	Series []ingester_client.NativeMetricMetadataSeries
	// Whether more series matched than the limit let through.
	Limited bool
	// When every ingester's native metadata has started, which is when the lookup covers the series' changes.
	CoverageStart int64
}

// NativeResourcesResult is a lookup of native resources, merged over the ingesters.
type NativeResourcesResult struct {
	// The series, or targets, in label order, but for NativeSeriesResources'.
	Series []ingester_client.NativeResourcesSeries
	// Whether more series, or targets, matched than the limit let through.
	Limited bool
	// When every ingester's native resources have started, which is when the lookup covers the series' changes.
	CoverageStart int64
	// For a lookup by reference: whether an ingester answered by labels instead, as one of an older build does, which
	// leaves the lookup's series unusable, since answers by labels and by reference don't merge.
	Inline bool
	// For a lookup by reference, Fetch fetches the values its versions refer to by their hashes, from the ingesters that
	// answered with them. The fetched responses count against the query's memory, until the lookup's release.
	Fetch func(ctx context.Context, identities, descriptions [][]byte) (NativeResourceValues, error)
}

// NativeMetricMetadata looks up the native metric metadata of the series matching any of the matcher sets, in the
// ingesters, and merges their answers. A tenant whose native metadata an ingester doesn't keep fails the lookup with
// an error ingester_client.IsNativeMetadataDisabled reports, and so does a lookup over an ingester's cap with
// ingester_client.IsNativeLookupTooManySeries.
func (d *Distributor) NativeMetricMetadata(ctx context.Context, matcherSets [][]*labels.Matcher, limit int) (NativeMetricMetadataResult, error) {
	req := &ingester_client.NativeMetricMetadataRequest{Limit: int64(limit)}
	var err error
	if req.MatcherSets, err = toLabelMatcherSets(matcherSets); err != nil {
		return NativeMetricMetadataResult{}, err
	}
	merge := newNativeLookupMerge[ingester_client.NativeMetricMetadataVersion]()
	err = d.nativeLookup(ctx, "Distributor.NativeMetricMetadata", matcherSets, func(ctx context.Context, client ingester_client.IngesterClient) error {
		stream, err := client.NativeMetricMetadata(ctx, req)
		if err != nil {
			return err
		}
		defer func() { _ = util.CloseAndExhaust[*ingester_client.NativeMetricMetadataResponse](stream) }()
		for {
			msg, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return err
			}
			if err := merge.addResponse(ctx, msg.Size(), msg.Limited, msg.CoverageStartMs, msg.SeriesVisited); err != nil {
				return err
			}
			for _, s := range msg.Series {
				merge.addSeries(s.Labels, s.Versions, s.Truncated, s.Coalesced)
			}
			// The merge has copied the labels, the only fields that refer to the buffer.
			msg.FreeBuffer()
		}
	})
	merge.close()
	if err != nil {
		return NativeMetricMetadataResult{}, err
	}
	merged, limited, coverageStart := merge.result(limit, ingester_client.MergeNativeMetricMetadataVersions)
	result := NativeMetricMetadataResult{Series: make([]ingester_client.NativeMetricMetadataSeries, 0, len(merged)), Limited: limited, CoverageStart: coverageStart}
	for _, s := range merged {
		result.Series = append(result.Series, ingester_client.NativeMetricMetadataSeries{Labels: s.labels, Versions: s.versions, Truncated: s.truncated, Coalesced: s.coalesced})
	}
	return result, nil
}

// NativeResources looks up the native resources in force during [start, end] of the series matching any of the
// matcher sets, or with groupByTarget, of their targets, in the ingesters, and merges their answers. It fails like
// NativeMetricMetadata does.
func (d *Distributor) NativeResources(ctx context.Context, matcherSets [][]*labels.Matcher, start, end int64, limit int, groupByTarget bool) (NativeResourcesResult, error) {
	result, _, err := d.nativeResources(ctx, matcherSets, start, end, limit, groupByTarget, nil, false, false)
	return result, err
}

// NativeSeriesResources is NativeResources by series, whose answers count against the query's memory tracker, from
// ctx, as each ingester's response arrives, so that the query's memory limit sees them before they're all held. Its
// caller calls release once it no longer needs them; on an error they're already released. The series are in no
// particular order, as its caller finds them by their labels: sorting a query's tens of thousands of inner series
// was most of the merge's result.
//
// By reference, each series comes by its labels' hashes, with and without the metric name, and each version by its
// values' hashes, which the result's Fetch resolves.
func (d *Distributor) NativeSeriesResources(ctx context.Context, matcherSets [][]*labels.Matcher, start, end int64, byReference bool) (result NativeResourcesResult, release func(), err error) {
	tracker, err := limiter.MemoryConsumptionTrackerFromContext(ctx)
	if err != nil {
		return NativeResourcesResult{}, nil, err
	}
	return d.nativeResources(ctx, matcherSets, start, end, 0, false, tracker, true, byReference)
}

// nativeResources is NativeResources, whose answers count against tracker when it's set, until release, and whose
// series are in no particular order when unsorted and without a limit. By reference, which takes neither a limit nor
// grouping by target, the series come by their labels' hashes, merged by them, unsorted.
func (d *Distributor) nativeResources(ctx context.Context, matcherSets [][]*labels.Matcher, start, end int64, limit int, groupByTarget bool, tracker *limiter.MemoryConsumptionTracker, unsorted, byReference bool) (NativeResourcesResult, func(), error) {
	req := &ingester_client.NativeResourcesRequest{StartTimestampMs: start, EndTimestampMs: end, Limit: int64(limit), GroupByTarget: groupByTarget}
	if byReference {
		if limit > 0 || groupByTarget {
			return NativeResourcesResult{}, nil, errors.New("a native resources lookup by reference takes neither a limit nor grouping by target")
		}
		// Always with the hash without the metric name: the lookup starts before the inner series it's matched to, which
		// tell whether they kept their names, and it costs about 9 bytes a series.
		req.ByReference, req.LabelsHashWithoutName = true, true
		unsorted = true
	}
	var err error
	if req.MatcherSets, err = toLabelMatcherSets(matcherSets); err != nil {
		return NativeResourcesResult{}, nil, err
	}
	merge := newNativeLookupMerge[ingester_client.NativeResourceVersion]()
	merge.tracker = tracker
	merge.unsorted = unsorted
	sources := newNativeValueSources()
	err = d.nativeLookup(ctx, "Distributor.NativeResources", matcherSets, func(ctx context.Context, client ingester_client.IngesterClient) error {
		stream, err := client.NativeResources(ctx, req)
		if err != nil {
			return err
		}
		defer func() { _ = util.CloseAndExhaust[*ingester_client.NativeResourcesResponse](stream) }()
		return readNativeResources(ctx, stream, client, merge, sources, byReference)
	})
	merge.close()
	sources.close()
	if err != nil {
		merge.release()
		return NativeResourcesResult{}, nil, err
	}
	mergeVersions := ingester_client.MergeNativeResourceVersions
	if byReference {
		mergeVersions = ingester_client.MergeNativeResourceVersionsByReference
	}
	merged, limited, coverageStart := merge.result(limit, mergeVersions)
	result := NativeResourcesResult{Series: make([]ingester_client.NativeResourcesSeries, 0, len(merged)), Limited: limited, CoverageStart: coverageStart, Inline: merge.isInline()}
	for _, s := range merged {
		result.Series = append(result.Series, ingester_client.NativeResourcesSeries{Labels: s.labels, LabelsHash: s.labelsHash, LabelsHashWithoutName: s.labelsHashWithoutName, Versions: s.versions, Coalesced: s.coalesced})
	}
	release := merge.release
	if byReference {
		fetched := &countedBytes{}
		result.Fetch = func(ctx context.Context, identities, descriptions [][]byte) (NativeResourceValues, error) {
			return sources.fetch(ctx, d.log, identities, descriptions, tracker, fetched)
		}
		release = func() {
			merge.release()
			fetched.release(tracker)
		}
	}
	return result, release, nil
}

// readNativeResources reads one ingester's answer to a native resources lookup into the merge. By reference, the
// ingester becomes a source of the values its answer refers to, once its answer is complete; and an ingester whose
// first batch isn't by reference, as one of an older build answers whatever the request asked, marks the lookup inline,
// and its series are left out.
func readNativeResources(ctx context.Context, stream ingester_client.Ingester_NativeResourcesClient, client ingester_client.IngesterClient, merge *nativeLookupMerge[ingester_client.NativeResourceVersion], sources *nativeValueSources, byReference bool) error {
	var answered map[nativeValueKey]struct{}
	if byReference {
		answered = map[nativeValueKey]struct{}{}
	}
	for first := true; ; first = false {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			if byReference {
				sources.add(client, answered)
			}
			return nil
		}
		if err != nil {
			return err
		}
		if first && byReference && !msg.ByReference {
			merge.setInline()
			msg.FreeBuffer()
			return nil
		}
		if err := merge.addResponse(ctx, msg.Size(), msg.Limited, msg.CoverageStartMs, msg.SeriesVisited); err != nil {
			return err
		}
		for _, s := range msg.Series {
			if !byReference {
				merge.addSeries(s.Labels, s.Versions, false, s.Coalesced)
				continue
			}
			merge.addSeriesByReference(s.LabelsHash, s.LabelsHashWithoutName, s.Versions, s.Coalesced)
			for _, v := range s.Versions {
				if key, ok := nativeValueKeyOf(true, v.Identity); ok {
					answered[key] = struct{}{}
				}
				if key, ok := nativeValueKeyOf(false, v.Description); ok {
					answered[key] = struct{}{}
				}
			}
		}
		// As for the metadata, the merge has copied the labels; the versions' hashes are copies already.
		msg.FreeBuffer()
	}
}

// nativeLookup runs lookup on the ingesters of every partition, or replication set, that the matcher sets' series may
// be in, until each one's quorum.
func (d *Distributor) nativeLookup(ctx context.Context, operation string, matcherSets [][]*labels.Matcher, lookup func(context.Context, ingester_client.IngesterClient) error) error {
	// Compartments route by the matchers of one set; with several, every compartment may have their series.
	var routing []*labels.Matcher
	if len(matcherSets) == 1 {
		routing = matcherSets[0]
	}
	replicationSets, err := d.getIngesterReplicationSetsForQuery(ctx, routing)
	if err != nil {
		return err
	}
	quorumConfig := d.queryQuorumConfigForReplicationSets(ctx, replicationSets)
	// Another ingester of the partition answers a disabled tenant, or a lookup over the cap, the same.
	quorumConfig.IsTerminalError = func(err error) bool {
		return ingester_client.IsNativeMetadataDisabled(err) || ingester_client.IsNativeLookupTooManySeries(err) || validation.IsLimitError(err)
	}
	_, err = forReplicationSetsWithQuorumConfig(ctx, d, replicationSets, quorumConfig, func(ctx context.Context, client ingester_client.IngesterClient) (struct{}, error) {
		log, ctx := spanlogger.New(ctx, d.log, tracer, operation)
		defer log.Finish()
		err := lookup(ctx, client)
		if err != nil && !errors.Is(globalerror.WrapGRPCErrorWithContextError(ctx, err), context.Canceled) {
			level.Debug(log).Log("msg", "native metadata lookup failed", "err", err)
		}
		return struct{}{}, err
	})
	return err
}

func toLabelMatcherSets(matcherSets [][]*labels.Matcher) ([]*ingester_client.LabelMatchers, error) {
	out := make([]*ingester_client.LabelMatchers, 0, len(matcherSets))
	for _, matchers := range matcherSets {
		m, err := ingester_client.ToLabelMatchers(matchers)
		if err != nil {
			return nil, err
		}
		out = append(out, &ingester_client.LabelMatchers{Matchers: m})
	}
	return out, nil
}

// nativeLookupMerge collects the ingesters' answers about each series, or target, to merge them by their change
// points. It's closed when the lookup returns: the requests the quorum cancelled may still be answering, since
// DoUntilQuorum doesn't wait for them, and their answers would otherwise change the merge while its result is taken.
type nativeLookupMerge[V any] struct {
	mtx    sync.Mutex
	closed bool
	// Whether an ingester answered a lookup by reference by labels.
	inline bool
	series map[string]*mergedNativeSeries[V]
	// By reference, which is unsorted and takes no limit, the series by their labels' hashes instead.
	byHash        map[uint64]*mergedNativeSeries[V]
	limited       bool
	coverageStart int64
	// The memory tracker the responses count against, if any, and how many bytes of them it holds.
	tracker *limiter.MemoryConsumptionTracker
	counted uint64
	// Whether the result leaves the series in no particular order, for a caller that finds them by their labels. A
	// limit, which keeps the first series in label order, sorts them anyway.
	unsorted bool
}

type mergedNativeSeries[V any] struct {
	labels []mimirpb.LabelAdapter
	// By reference, the labels' hashes instead.
	labelsHash, labelsHashWithoutName uint64
	answers                           [][]V
	versions                          []V
	truncated, coalesced              bool
}

func newNativeLookupMerge[V any]() *nativeLookupMerge[V] {
	return &nativeLookupMerge[V]{series: map[string]*mergedNativeSeries[V]{}, byHash: map[uint64]*mergedNativeSeries[V]{}, coverageStart: math.MinInt64}
}

// addResponse adds a response's lookup-wide fields, and counts its bytes and the series its ingester visited for the
// query's stats, and its bytes against the merge's memory tracker, if any, failing past the query's limit.
func (m *nativeLookupMerge[V]) addResponse(ctx context.Context, size int, limited bool, coverageStart, seriesVisited int64) error {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	if m.closed {
		return nil
	}
	if m.tracker != nil {
		if err := m.tracker.IncreaseMemoryConsumption(uint64(size), limiter.NativeLookupResponses); err != nil {
			return err
		}
		m.counted += uint64(size)
	}
	queryStats := stats.FromContext(ctx)
	queryStats.AddNativeLookupResponseBytes(uint64(size))
	queryStats.AddNativeLookupSeriesVisited(uint64(seriesVisited))
	m.limited = m.limited || limited
	// The merged lookup covers the series' changes from when every ingester's native metadata has started.
	m.coverageStart = max(m.coverageStart, coverageStart)
	return nil
}

func (m *nativeLookupMerge[V]) addSeries(lbls []mimirpb.LabelAdapter, versions []V, truncated, coalesced bool) {
	key := nativeSeriesKey(lbls)
	m.mtx.Lock()
	defer m.mtx.Unlock()
	if m.closed {
		return
	}
	s, ok := m.series[key]
	if !ok {
		// The labels refer to the response's buffer.
		s = &mergedNativeSeries[V]{labels: make([]mimirpb.LabelAdapter, len(lbls))}
		for i, l := range lbls {
			s.labels[i] = mimirpb.LabelAdapter{Name: strings.Clone(l.Name), Value: strings.Clone(l.Value)}
		}
		m.series[key] = s
	}
	s.answers = append(s.answers, versions)
	s.truncated = s.truncated || truncated
	s.coalesced = s.coalesced || coalesced
}

// addSeriesByReference is addSeries for a lookup by reference, whose series come by their labels' hashes, which they
// merge by.
func (m *nativeLookupMerge[V]) addSeriesByReference(hash, hashWithoutName uint64, versions []V, coalesced bool) {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	if m.closed {
		return
	}
	s, ok := m.byHash[hash]
	if !ok {
		s = &mergedNativeSeries[V]{labelsHash: hash, labelsHashWithoutName: hashWithoutName}
		m.byHash[hash] = s
	}
	s.answers = append(s.answers, versions)
	s.coalesced = s.coalesced || coalesced
}

func (m *nativeLookupMerge[V]) setInline() {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	if !m.closed {
		m.inline = true
	}
}

func (m *nativeLookupMerge[V]) isInline() bool {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	return m.inline
}

// close stops the merge from taking answers.
func (m *nativeLookupMerge[V]) close() {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	m.closed = true
}

// release gives back what the responses were counted for. Once closed, no response counts any more, so a second call
// has nothing to give back.
func (m *nativeLookupMerge[V]) release() {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	if m.tracker != nil && m.counted > 0 {
		m.tracker.DecreaseMemoryConsumption(m.counted, limiter.NativeLookupResponses)
		m.counted = 0
	}
}

// result is the merged series in label order, unless the merge is unsorted, at most limit of them when positive,
// whether more matched, here or in an ingester, and when the lookup covers the series' changes from.
func (m *nativeLookupMerge[V]) result(limit int, mergeVersions func([][]V) []V) ([]*mergedNativeSeries[V], bool, int64) {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	if m.unsorted && limit <= 0 {
		out := make([]*mergedNativeSeries[V], 0, len(m.series)+len(m.byHash))
		for _, s := range m.series {
			s.versions = mergeVersions(s.answers)
			out = append(out, s)
		}
		for _, s := range m.byHash {
			s.versions = mergeVersions(s.answers)
			out = append(out, s)
		}
		return out, m.limited, m.coverageStart
	}
	// Each series' labels are converted once for the sort: converting them in the comparison would convert them about
	// log2(n) times each, which for a lookup by series of a query's tens of thousands of inner series was most of it.
	type labeled struct {
		series *mergedNativeSeries[V]
		labels labels.Labels
	}
	sorted := make([]labeled, 0, len(m.series))
	for _, s := range m.series {
		s.versions = mergeVersions(s.answers)
		sorted = append(sorted, labeled{series: s, labels: mimirpb.FromLabelAdaptersToLabels(s.labels)})
	}
	slices.SortFunc(sorted, func(a, b labeled) int { return labels.Compare(a.labels, b.labels) })
	out := make([]*mergedNativeSeries[V], 0, len(sorted))
	for _, s := range sorted {
		out = append(out, s.series)
	}
	limited := m.limited
	if limit > 0 && len(out) > limit {
		out, limited = out[:limit], true
	}
	return out, limited, m.coverageStart
}

func nativeSeriesKey(lbls []mimirpb.LabelAdapter) string {
	var b strings.Builder
	for _, l := range lbls {
		b.WriteString(l.Name)
		b.WriteByte(0xff)
		b.WriteString(l.Value)
		b.WriteByte(0xff)
	}
	return b.String()
}
