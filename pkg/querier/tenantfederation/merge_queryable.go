// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/querier/tenantfederation/merge_queryable.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package tenantfederation

import (
	"context"
	stderrors "errors"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/concurrency"
	"github.com/grafana/dskit/tenant"
	"github.com/grafana/dskit/user"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/metadata"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/util/annotations"

	querierapi "github.com/grafana/mimir/pkg/querier/api"
	"github.com/grafana/mimir/pkg/streaminglabelvalues"
	"github.com/grafana/mimir/pkg/util/spanlogger"
)

// searcher is the cross-source Mimir search interface that mergeQuerier
// defers to when a request targets the search endpoints. Declared locally
// to avoid an import cycle on pkg/querier; MUST stay in lock-step with
// pkg/querier.mimirSearcher.
type searcher interface {
	SearchLabelNames(ctx context.Context, params *streaminglabelvalues.Params, hints *storage.SearchHints, matchers ...*labels.Matcher) storage.SearchResultSet
	SearchLabelValues(ctx context.Context, name string, params *streaminglabelvalues.Params, hints *storage.SearchHints, matchers ...*labels.Matcher) storage.SearchResultSet
}

// NewQueryable returns a queryable that iterates through all the tenant IDs
// that are part of the request and aggregates the query results for tenant.
// By setting bypassWithSingleID to true the mergeQuerier gets bypassed
// and results for requests with a single ID will not contain the
// "__tenant_id__" label. This allows for a smoother transition, when enabling
// tenant federation in a cluster.
// The result contains a label "__tenant_id__" to identify the tenant ID that
// it originally resulted from.
// If the label "__tenant_id__" already exists, its value is overwritten
// by the tenant ID and the previous value is exposed through a new label
// prefixed with "original_". This behaviour is not implemented recursively.
func NewQueryable(upstream storage.Queryable, bypassWithSingleID bool, maxConcurrency int, reg prometheus.Registerer, logger log.Logger) storage.Queryable {
	callbacks := MergeQueryableCallbacks{
		Querier: func(mint, maxt int64) (MergeQuerierUpstream, error) {
			q, err := upstream.Querier(mint, maxt)
			if err != nil {
				return nil, errors.Wrap(err, "construct querier")
			}

			return &tenantQuerier{
				upstream: q,
			}, nil
		},
	}
	if sampler, ok := upstream.(storage.CostStatsQueryable); ok {
		callbacks.SampleQueryCost = sampler.SampleQueryCost
	}
	return NewMergeQueryable(defaultTenantLabel, callbacks, tenant.NewMultiResolver(), bypassWithSingleID, maxConcurrency, reg, logger, nil)
}

// MergeQueryableCallbacks contains callbacks to NewMergeQueryable, for customizing its behaviour.
type MergeQueryableCallbacks struct {
	// Querier returns a MergeQuerierUpstream implementation for mint and maxt.
	Querier func(mint, maxt int64) (MergeQuerierUpstream, error)
	// SampleQueryCost optionally forwards bounded query cost sampling for single-tenant bypass requests.
	SampleQueryCost func(ctx context.Context, mint, maxt int64, skipHistogramBuckets bool, matchers ...*labels.Matcher) (storage.CostSamplingStats, annotations.Annotations, error)
}

// MergeQuerierUpstream mirrors storage.Querier, except every query method also takes a federation ID.
type MergeQuerierUpstream interface {
	Select(ctx context.Context, id string, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet
	LabelValues(ctx context.Context, id string, name string, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error)
	LabelNames(ctx context.Context, id string, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error)
	SearchLabelNames(ctx context.Context, id string, params *streaminglabelvalues.Params, hints *storage.SearchHints, matchers ...*labels.Matcher) storage.SearchResultSet
	SearchLabelValues(ctx context.Context, id string, name string, params *streaminglabelvalues.Params, hints *storage.SearchHints, matchers ...*labels.Matcher) storage.SearchResultSet
	FetchMetricMetadata(ctx context.Context, id string, names []string) (map[string]metadata.Metadata, error)
	Close() error
}

// tenantQuerier implements MergeQuerierUpstream, wrapping a storage.Querier.
// The federation ID gets injected into the context as a tenant ID.
type tenantQuerier struct {
	upstream storage.Querier
}

func (q *tenantQuerier) Select(ctx context.Context, id string, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	return q.upstream.Select(user.InjectOrgID(ctx, id), sortSeries, hints, matchers...)
}

func (q *tenantQuerier) LabelValues(ctx context.Context, id string, name string, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return q.upstream.LabelValues(user.InjectOrgID(ctx, id), name, hints, matchers...)
}

func (q *tenantQuerier) LabelNames(ctx context.Context, id string, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return q.upstream.LabelNames(user.InjectOrgID(ctx, id), hints, matchers...)
}

// SearchLabelNames type-asserts the upstream to the local search interface
// and forwards the call with the per-tenant org ID injected.
func (q *tenantQuerier) SearchLabelNames(ctx context.Context, id string, params *streaminglabelvalues.Params, hints *storage.SearchHints, matchers ...*labels.Matcher) storage.SearchResultSet {
	s, ok := q.upstream.(searcher)
	if !ok {
		return storage.ErrSearchResultSet(errors.Errorf("upstream %T does not support search", q.upstream))
	}
	return s.SearchLabelNames(user.InjectOrgID(ctx, id), params, hints, matchers...)
}

// SearchLabelValues mirrors SearchLabelNames with the label name parameter.
func (q *tenantQuerier) SearchLabelValues(ctx context.Context, id string, name string, params *streaminglabelvalues.Params, hints *storage.SearchHints, matchers ...*labels.Matcher) storage.SearchResultSet {
	s, ok := q.upstream.(searcher)
	if !ok {
		return storage.ErrSearchResultSet(errors.Errorf("upstream %T does not support search", q.upstream))
	}
	return s.SearchLabelValues(user.InjectOrgID(ctx, id), name, params, hints, matchers...)
}

// FetchMetricMetadata forwards the metadata fetch to the upstream with the
// per-tenant org ID injected.
func (q *tenantQuerier) FetchMetricMetadata(ctx context.Context, id string, names []string) (map[string]metadata.Metadata, error) {
	f, ok := q.upstream.(querierapi.MetricMetadataFetcher)
	if !ok {
		return nil, errors.Errorf("upstream %T does not support metric metadata fetch", q.upstream)
	}
	// The tenant is already selected (its org ID is injected below), so no
	// selector sets are forwarded — scoping happened in the caller.
	return f.FetchMetricMetadata(user.InjectOrgID(ctx, id), names, nil)
}

func (q *tenantQuerier) Close() error {
	return q.upstream.Close()
}

// NewMergeQueryable returns a queryable that merges results for all involved
// federation IDs. The underlying querier is returned by a callback in
// MergeQueryableCallbacks.
//
// By setting bypassWithSingleID to true the mergeQuerier gets bypassed,
// and results for requests with a single ID will not contain the ID label.
// This allows for a smoother transition, when enabling tenant federation in a
// cluster.
//
// Each result contains a label `idLabelName` to identify the federation ID it originally resulted from.
// If the label `idLabelName` already exists, its value is overwritten and
// the previous value is exposed through a new label prefixed with "original_".
// This behaviour is not implemented recursively.
//
// Passing in multiTenantSelectFunc allows for customizing the behavior of the
// Select method that is used to query multiple tenants in parallel. When left
// nil, the default behavior is used.
func NewMergeQueryable(idLabelName string, callbacks MergeQueryableCallbacks, resolver tenant.Resolver, bypassWithSingleID bool, maxConcurrency int, reg prometheus.Registerer, logger log.Logger, multiTenantSelectFunc MultiTenantSelectFunc) storage.Queryable {
	if multiTenantSelectFunc == nil {
		multiTenantSelectFunc = defaultMultiTenantSelectFunc
	}
	metrics := mergeQueryableMetrics{
		tenantsQueried: promauto.With(reg).NewHistogram(prometheus.HistogramOpts{
			Name:    "cortex_querier_federation_tenants_queried",
			Help:    "Number of tenants queried for a single standard query.",
			Buckets: []float64{1, 2, 4, 8, 16, 32},
		}),

		// Experimental: Observe time to kick off upstream query jobs as a native histogram
		upstreamQueryWaitDuration: promauto.With(reg).NewHistogram(prometheus.HistogramOpts{
			Name:                            "cortex_querier_federation_upstream_query_wait_duration_seconds",
			Help:                            "Time spent waiting to run upstream queries",
			NativeHistogramBucketFactor:     1.1,
			NativeHistogramMaxBucketNumber:  100,
			NativeHistogramMinResetDuration: 1 * time.Hour,
		}),
	}
	// Note that we allow tenant.Resolver to be injected instead of using the
	// tenant.TenantIDs() method because GEM needs to inject different behavior
	// here for the cluster federation feature.
	return &mergeQueryable{
		logger:                logger,
		idLabelName:           idLabelName,
		callbacks:             callbacks,
		resolver:              resolver,
		bypassWithSingleID:    bypassWithSingleID,
		maxConcurrency:        maxConcurrency,
		multiTenantSelectFunc: multiTenantSelectFunc,
		mergeQueryableMetrics: metrics,
	}
}

type mergeQueryable struct {
	logger                log.Logger
	idLabelName           string
	bypassWithSingleID    bool
	callbacks             MergeQueryableCallbacks
	resolver              tenant.Resolver
	maxConcurrency        int
	multiTenantSelectFunc MultiTenantSelectFunc

	mergeQueryableMetrics
}

type mergeQueryableMetrics struct {
	tenantsQueried            prometheus.Histogram
	upstreamQueryWaitDuration prometheus.Histogram
}

// Querier returns a new mergeQuerier, which aggregates results for multiple federation IDs
// into a single result.
func (m *mergeQueryable) Querier(mint int64, maxt int64) (storage.Querier, error) {
	upstream, err := m.callbacks.Querier(mint, maxt)
	if err != nil {
		return nil, err
	}
	return &mergeQuerier{
		logger:                    m.logger,
		idLabelName:               m.idLabelName,
		callbacks:                 m.callbacks,
		resolver:                  m.resolver,
		upstream:                  upstream,
		maxConcurrency:            m.maxConcurrency,
		bypassWithSingleID:        m.bypassWithSingleID,
		tenantsQueried:            m.tenantsQueried,
		upstreamQueryWaitDuration: m.upstreamQueryWaitDuration,
		multiTenantSelectFunc:     m.multiTenantSelectFunc,
	}, nil
}

// SampleQueryCost forwards bounded sampling only when single-tenant bypass applies;
// multi-tenant federated queries fall back to configured estimates.
func (m *mergeQueryable) SampleQueryCost(ctx context.Context, mint, maxt int64, skipHistogramBuckets bool, matchers ...*labels.Matcher) (storage.CostSamplingStats, annotations.Annotations, error) {
	if m.callbacks.SampleQueryCost == nil || !m.bypassWithSingleID {
		return storage.CostSamplingStats{}, nil, storage.ErrCostSamplingUnsupported
	}
	ids, err := m.resolver.TenantIDs(ctx)
	if err != nil {
		return storage.CostSamplingStats{}, nil, err
	}
	if len(ids) != 1 {
		return storage.CostSamplingStats{}, nil, storage.ErrCostSamplingUnsupported
	}
	return m.callbacks.SampleQueryCost(user.InjectOrgID(ctx, ids[0]), mint, maxt, skipHistogramBuckets, matchers...)
}

// mergeQuerier aggregates the results for involved federation IDs, and adds a
// label `idLabelName` to identify the ID each metric resulted from.
// If the label `idLabelName` already exists, its value is overwritten and
// the previous value is exposed through a new label prefixed with "original_".
// This behaviour is not implemented recursively
type mergeQuerier struct {
	logger                    log.Logger
	callbacks                 MergeQueryableCallbacks
	resolver                  tenant.Resolver
	upstream                  MergeQuerierUpstream
	idLabelName               string
	maxConcurrency            int
	bypassWithSingleID        bool
	tenantsQueried            prometheus.Histogram
	upstreamQueryWaitDuration prometheus.Histogram
	multiTenantSelectFunc     MultiTenantSelectFunc
}

// LabelValues returns all potential values for a label name given involved federation IDs.
// It is not safe to use the strings beyond the lifefime of the querier.
// For the label `idLabelName` it will return all the underlying IDs available.
// For the label "original_" + `idLabelName it will return all values
// for the original `idLabelName` label.
func (m *mergeQuerier) LabelValues(ctx context.Context, name string, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	ids, err := m.resolver.TenantIDs(ctx)
	if err != nil {
		return nil, nil, err
	}

	m.tenantsQueried.Observe(float64(len(ids)))
	if m.bypassWithSingleID && len(ids) == 1 {
		return m.upstream.LabelValues(ctx, ids[0], name, hints, matchers...)
	}

	spanlog, ctx := spanlogger.New(ctx, m.logger, tracer, "mergeQuerier.LabelValues")
	defer spanlog.Finish()

	matchedIDs, filteredMatchers := FilterValuesByMatchers(m.idLabelName, ids, matchers...)

	if name == m.idLabelName {
		labelValues := make([]string, 0, len(matchedIDs))
		for _, id := range ids {
			if _, matched := matchedIDs[id]; matched {
				labelValues = append(labelValues, id)
			}
		}
		return labelValues, nil, nil
	}

	// ensure the name of a retained label gets handled under the original
	// label name
	if name == retainExistingPrefix+m.idLabelName {
		name = m.idLabelName
	}

	return m.mergeDistinctStringSliceWithTenants(ctx, matchedIDs, func(ctx context.Context, id string) ([]string, annotations.Annotations, error) {
		return m.upstream.LabelValues(ctx, id, name, hints, filteredMatchers...)
	})
}

// LabelNames returns all the unique label names present for involved federation IDs.
// It also adds the `idLabelName` and if present in the original results the original `idLabelName`.
func (m *mergeQuerier) LabelNames(ctx context.Context, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	ids, err := m.resolver.TenantIDs(ctx)
	if err != nil {
		return nil, nil, err
	}

	m.tenantsQueried.Observe(float64(len(ids)))
	if m.bypassWithSingleID && len(ids) == 1 {
		return m.upstream.LabelNames(ctx, ids[0], hints, matchers...)
	}

	spanlog, ctx := spanlogger.New(ctx, m.logger, tracer, "mergeQuerier.LabelNames")
	defer spanlog.Finish()

	matchedIDs, filteredMatchers := FilterValuesByMatchers(m.idLabelName, ids, matchers...)

	labelNames, warnings, err := m.mergeDistinctStringSliceWithTenants(ctx, matchedIDs, func(ctx context.Context, id string) ([]string, annotations.Annotations, error) {
		return m.upstream.LabelNames(ctx, id, hints, filteredMatchers...)
	})
	if err != nil {
		return nil, nil, err
	}

	// check if the `idLabelName` exists in the original result
	var idLabelNameExists bool
	labelPos := sort.SearchStrings(labelNames, m.idLabelName)
	if labelPos < len(labelNames) && labelNames[labelPos] == m.idLabelName {
		idLabelNameExists = true
	}

	labelToAdd := m.idLabelName

	// if `idLabelName` already exists, we need to add the name prefix with
	// retainExistingPrefix.
	if idLabelNameExists {
		labelToAdd = retainExistingPrefix + m.idLabelName
		labelPos = sort.SearchStrings(labelNames, labelToAdd)
	}

	// insert label at the correct position
	labelNames = append(labelNames, "")
	copy(labelNames[labelPos+1:], labelNames[labelPos:])
	labelNames[labelPos] = labelToAdd

	return labelNames, warnings, nil
}

// SearchLabelNames fans out the search RPC across involved federation IDs,
// merging each per-tenant SearchResultSet via storage.MergeSearchResultSets.
//
// Limitations: the result does NOT add the idLabelName synthetic label that
// LabelNames adds. Search results carry only the underlying label names that
// each per-tenant querier emits; the federation layer simply unions them.
func (m *mergeQuerier) SearchLabelNames(ctx context.Context, params *streaminglabelvalues.Params, hints *storage.SearchHints, matchers ...*labels.Matcher) storage.SearchResultSet {
	ids, err := m.resolver.TenantIDs(ctx)
	if err != nil {
		return storage.ErrSearchResultSet(err)
	}

	m.tenantsQueried.Observe(float64(len(ids)))
	if m.bypassWithSingleID && len(ids) == 1 {
		return m.upstream.SearchLabelNames(ctx, ids[0], params, hints, matchers...)
	}

	jobs, filteredMatchers := tenantJobsForSearch(m.idLabelName, ids, matchers)
	// Single-job fast path: no fan-out, no merge wrapper. The upstream
	// call already honours hints (ordering, limit, filter) for its single
	// source; MergeSearchResultSets with a one-element input would just
	// pass them through with extra allocations.
	if len(jobs) == 1 {
		return m.upstream.SearchLabelNames(ctx, jobs[0], params, hints, filteredMatchers...)
	}
	sets := make([]storage.SearchResultSet, len(jobs))
	// We don't use the context passed to the per-job closure: the opened
	// SearchResultSets are iterated AFTER ForEachJob returns, and the per-job
	// ctx is cancelled at that point. Bind to the outer ctx instead, matching
	// the explicit hazard noted in defaultMultiTenantSelectFunc.
	run := func(_ context.Context, idx int) error {
		sets[idx] = m.upstream.SearchLabelNames(ctx, jobs[idx], params, hints, filteredMatchers...)
		return nil
	}
	if err := concurrency.ForEachJob(ctx, len(jobs), m.maxConcurrency, run); err != nil {
		return storage.ErrSearchResultSet(err)
	}
	return storage.MergeSearchResultSets(sets, hints)
}

// SearchLabelValues mirrors SearchLabelNames with the label name parameter.
//
// Two cases are special-cased before the fan-out, mirroring LabelValues:
//   - name == idLabelName: return the matched federation IDs themselves
//     filtered by params and ordered/limited by hints. Per-tenant queriers
//     don't carry this synthetic label, so without this case the result
//     would be empty (inconsistent with LabelValues).
//   - name == retainExistingPrefix+idLabelName: the caller wants the real
//     label values stored on the per-tenant series, exposed under the
//     prefixed name when the federation layer detected a collision. The
//     name is rewritten back to idLabelName and forwarded.
//
// In single-tenant bypass mode (bypassWithSingleID && len(ids)==1) the
// synthetic label is not injected; the call is forwarded as-is, mirroring
// LabelValues' bypass semantics so the synthetic label only appears when
// federation is actually doing work.
func (m *mergeQuerier) SearchLabelValues(ctx context.Context, name string, params *streaminglabelvalues.Params, hints *storage.SearchHints, matchers ...*labels.Matcher) storage.SearchResultSet {
	ids, err := m.resolver.TenantIDs(ctx)
	if err != nil {
		return storage.ErrSearchResultSet(err)
	}

	m.tenantsQueried.Observe(float64(len(ids)))
	if m.bypassWithSingleID && len(ids) == 1 {
		return m.upstream.SearchLabelValues(ctx, ids[0], name, params, hints, matchers...)
	}

	// The id-label and retain-prefix special cases need the set form of
	// matchedIDs; the fast path used elsewhere returns nil for matchedIDs
	// when no id-label matcher was supplied, so detect those names first
	// and fall back to the full filter when they apply.
	if name == m.idLabelName {
		matchedIDs, _ := FilterValuesByMatchers(m.idLabelName, ids, matchers...)
		return searchSyntheticIDs(ctx, ids, matchedIDs, params, hints)
	}

	// ensure the name of a retained label gets handled under the original
	// label name
	if name == retainExistingPrefix+m.idLabelName {
		name = m.idLabelName
	}

	jobs, filteredMatchers := tenantJobsForSearch(m.idLabelName, ids, matchers)
	// Single-job fast path: same rationale as SearchLabelNames above.
	if len(jobs) == 1 {
		return m.upstream.SearchLabelValues(ctx, jobs[0], name, params, hints, filteredMatchers...)
	}
	sets := make([]storage.SearchResultSet, len(jobs))
	run := func(_ context.Context, idx int) error {
		sets[idx] = m.upstream.SearchLabelValues(ctx, jobs[idx], name, params, hints, filteredMatchers...)
		return nil
	}
	if err := concurrency.ForEachJob(ctx, len(jobs), m.maxConcurrency, run); err != nil {
		return storage.ErrSearchResultSet(err)
	}
	return storage.MergeSearchResultSets(sets, hints)
}

// FetchMetricMetadata fetches metric metadata across the federation IDs the
// request's selectors scope to and unions the per-tenant results by metric
// name. When a name exists in several tenants, the first tenant wins, so the
// union is deterministic: jobs is sorted below. A tenant whose fetch fails is
// logged and skipped. The map still holds the metadata of the other tenants,
// and the error joins the tenant errors, so the caller can warn the client.
//
// Only the tenant dimension of the selectors is honoured. metadataTenantJobs
// unions the __tenant_id__ scope of each OR-ed selector set, so metadata is
// fetched from exactly the tenants the search touched (e.g. a search scoped to
// t2 OR t3 never enriches from an excluded tenant). A selector without a
// tenant matcher matches every tenant, so it widens the fetch to all of them.
//
// Any other matcher (e.g. env="dev") cannot filter metadata: the ingester
// stores it keyed by (tenant, metric name) with no series labels attached (see
// userMetricsMetadata), so it has no way to tell the env="dev" gauge "foo" from
// the env="prod" counter "foo" — both are just records under "foo". When a name
// carries several such records the fetch is best-effort and returns an
// arbitrary one. This is a property of the metadata store, not federation: the
// same limitation applies to a single tenant.
func (m *mergeQuerier) FetchMetricMetadata(ctx context.Context, names []string, matcherSets [][]*labels.Matcher) (map[string]metadata.Metadata, error) {
	ids, err := m.resolver.TenantIDs(ctx)
	if err != nil {
		return nil, err
	}

	// metadataTenantJobs builds jobs from a map, so sort to keep the "first
	// tenant by sorted ID wins" tie-break deterministic.
	jobs := metadataTenantJobs(m.idLabelName, ids, matcherSets)
	slices.Sort(jobs)
	if len(jobs) == 1 {
		return m.upstream.FetchMetricMetadata(ctx, jobs[0], names)
	}

	perTenant := make([]map[string]metadata.Metadata, len(jobs))
	errs := make([]error, len(jobs))
	run := func(_ context.Context, idx int) error {
		perTenant[idx], errs[idx] = m.upstream.FetchMetricMetadata(ctx, jobs[idx], names)
		return nil
	}
	if err := concurrency.ForEachJob(ctx, len(jobs), m.maxConcurrency, run); err != nil {
		return nil, err
	}

	out := make(map[string]metadata.Metadata)
	var fetchErrs []error
	for i, id := range jobs {
		if errs[i] != nil {
			level.Warn(m.logger).Log("msg", "failed to fetch metric metadata for a tenant during federated search enrichment", "tenant", id, "err", errs[i])
			fetchErrs = append(fetchErrs, errors.Wrapf(errs[i], "tenant %s", id))
			continue
		}
		for name, md := range perTenant[i] {
			if _, ok := out[name]; !ok {
				out[name] = md
			}
		}
	}
	return out, stderrors.Join(fetchErrs...)
}

// searchSyntheticIDs builds a SearchResultSet whose values are the matched
// federation IDs themselves, filtered/cursored/ordered/limited per params and
// hints.
// ids preserves the resolver's original list (used only as the iteration
// source); matchedIDs is the subset surviving tenant matchers. params is
// authoritative for the filter; any hints.Filter the caller already set is
// overwritten, matching the per-leaf semantics described on mimirSearcher
// (params travel separately from the opaque hints.Filter).
func searchSyntheticIDs(ctx context.Context, ids []string, matchedIDs map[string]struct{}, params *streaminglabelvalues.Params, hints *storage.SearchHints) storage.SearchResultSet {
	values := make([]string, 0, len(matchedIDs))
	for _, id := range ids {
		if _, ok := matchedIDs[id]; ok {
			values = append(values, id)
		}
	}
	// ApplySearchHints relies on ascending input for its OrderByValueAsc
	// fast path and its OrderByValueDesc reverse; the resolver does not
	// guarantee that, so sort here.
	sort.Strings(values)

	var hintsCopy storage.SearchHints
	if hints != nil {
		hintsCopy = *hints
	}
	values, filter, err := streaminglabelvalues.BuildSortedSearch(values, params, hintsCopy.OrderBy)
	if err != nil {
		return storage.ErrSearchResultSet(err)
	}
	hintsCopy.Filter = filter
	results, err := storage.ApplySearchHints(ctx, values, &hintsCopy)
	if err != nil {
		return storage.ErrSearchResultSet(err)
	}
	return storage.NewSearchResultSetFromSlice(results, nil)
}

type stringSliceFunc func(context.Context, string) ([]string, annotations.Annotations, error)

type stringSliceFuncJob struct {
	id       string
	result   []string
	warnings annotations.Annotations
}

// mergeDistinctStringSliceWithTenants aggregates stringSliceFunc call
// results for provided tenants. It removes duplicates and sorts the result.
// It doesn't require the output of the stringSliceFunc to be sorted, as results
// of LabelValues are not sorted.
func (m *mergeQuerier) mergeDistinctStringSliceWithTenants(ctx context.Context, ids map[string]struct{}, f stringSliceFunc) ([]string, annotations.Annotations, error) {
	jobs := make([]*stringSliceFuncJob, 0, len(ids))
	for id := range ids {
		jobs = append(jobs, &stringSliceFuncJob{
			id: id,
		})
	}

	run := func(ctx context.Context, idx int) (err error) {
		job := jobs[idx]
		job.result, job.warnings, err = f(ctx, job.id)
		if err != nil {
			return errors.Wrapf(err, "error querying %s %s", rewriteLabelName(m.idLabelName), job.id)
		}

		return nil
	}

	err := concurrency.ForEachJob(ctx, len(jobs), m.maxConcurrency, run)
	if err != nil {
		return nil, nil, err
	}

	// aggregate warnings and deduplicate string results
	var warnings annotations.Annotations
	resultMap := make(map[string]struct{})
	for _, job := range jobs {
		for _, e := range job.result {
			resultMap[e] = struct{}{}
		}

		for _, w := range job.warnings {
			warnings.Add(errors.Wrapf(w, "warning querying %s %s", rewriteLabelName(m.idLabelName), job.id))
		}
	}

	result := make([]string, 0, len(resultMap))
	for e := range resultMap {
		result = append(result, e)
	}
	slices.Sort(result)
	return result, warnings, nil
}

// Close releases the resources of the Querier.
func (m *mergeQuerier) Close() error {
	return m.upstream.Close()
}

// Select returns a set of series that matches the given label matchers, given involved federation IDs.
// If the `idLabelName` is matched on, it only considers matching IDs.
// The forwarded labelSelector does not contain those that operate on `idLabelName`.
func (m *mergeQuerier) Select(ctx context.Context, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	start := time.Now()
	ids, err := m.resolver.TenantIDs(ctx)
	if err != nil {
		return storage.ErrSeriesSet(err)
	}

	m.tenantsQueried.Observe(float64(len(ids)))
	if m.bypassWithSingleID && len(ids) == 1 {
		return m.upstream.Select(ctx, ids[0], sortSeries, hints, matchers...)
	}

	spanlog, ctx := spanlogger.New(ctx, m.logger, tracer, "mergeQuerier.Select")
	defer spanlog.Finish()

	matchedIDs, filteredMatchers := FilterValuesByMatchers(m.idLabelName, ids, matchers...)

	jobs := make([]string, 0, len(matchedIDs))
	for id := range matchedIDs {
		jobs = append(jobs, id)
	}

	wrMergeQuerier := waitRecordingMergeQuerier{
		start:                     start,
		upstreamQueryWaitDuration: m.upstreamQueryWaitDuration,
		upstream:                  m.upstream,
	}

	return m.multiTenantSelectFunc(ctx, jobs, wrMergeQuerier, m.idLabelName, m.maxConcurrency, sortSeries, hints, filteredMatchers...)
}

// MultiTenantSelectFunc is an overrideable function that queries multiple tenants in parallel.
// By default, jobs would be the list of tenant IDs, idLabelName is used to add a label to the series
// to identify the tenant it belongs to, maxConcurrency is the maximum number of concurrent queries allowed,
// and ctx, sortSeries, hints, and matchers are the same as the Select method.
type MultiTenantSelectFunc func(ctx context.Context, jobs []string, selMergeQuerier SelectMergeQuerier, idLabelName string, maxConcurrency int, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet

func defaultMultiTenantSelectFunc(ctx context.Context, jobs []string, selMergeQuerier SelectMergeQuerier, idLabelName string, maxConcurrency int, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	seriesSets := make([]storage.SeriesSet, len(jobs))

	// We don't use the context passed to this function, since the context has to live longer
	// than the call to ForEachJob (i.e. as long as seriesSets)
	run := func(_ context.Context, idx int) error {
		id := jobs[idx]
		seriesSets[idx] = NewAddLabelsSeriesSet(
			selMergeQuerier.Select(ctx, id, sortSeries, hints, matchers...),
			[]labels.Label{
				{
					Name:  idLabelName,
					Value: id,
				},
			},
		)
		return nil
	}

	if err := concurrency.ForEachJob(ctx, len(jobs), maxConcurrency, run); err != nil {
		return storage.ErrSeriesSet(err)
	}

	return storage.NewMergeSeriesSet(seriesSets, 0, storage.ChainedSeriesMerge)
}

type SelectMergeQuerier interface {
	Select(ctx context.Context, id string, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet
}

// waitRecordingMergeQuerier is a wrapper for MergeQuerierUpstream that records the time it took to start
// the upstream query.
type waitRecordingMergeQuerier struct {
	start                     time.Time
	upstreamQueryWaitDuration prometheus.Histogram
	upstream                  MergeQuerierUpstream
}

func (q waitRecordingMergeQuerier) Select(ctx context.Context, id string, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	q.upstreamQueryWaitDuration.Observe(time.Since(q.start).Seconds())
	return q.upstream.Select(ctx, id, sortSeries, hints, matchers...)
}

type addLabelsSeriesSet struct {
	upstream   storage.SeriesSet
	labels     []labels.Label
	currSeries storage.Series
}

func NewAddLabelsSeriesSet(upstream storage.SeriesSet, labels []labels.Label) storage.SeriesSet {
	return &addLabelsSeriesSet{
		upstream: upstream,
		labels:   labels,
	}
}

func (m *addLabelsSeriesSet) Next() bool {
	m.currSeries = nil
	return m.upstream.Next()
}

// At returns full series. Returned series should be iteratable even after Next is called.
func (m *addLabelsSeriesSet) At() storage.Series {
	if m.currSeries == nil {
		upstream := m.upstream.At()
		m.currSeries = &addLabelsSeries{
			upstream: upstream,
			labels:   setLabelsRetainExisting(upstream.Labels(), m.labels...),
		}
	}
	return m.currSeries
}

// Err returns the error that iteration has failed with.
// When an error occurs, set cannot continue to iterate.
func (m *addLabelsSeriesSet) Err() error {
	return errors.Wrapf(m.upstream.Err(), "error querying %s", labelsToString(m.labels))
}

// Warnings returns a collection of warnings for the whole set.
// Warnings could be returned even if iteration has not failed with an error.
func (m *addLabelsSeriesSet) Warnings() annotations.Annotations {
	upstream := m.upstream.Warnings()
	warnings := make(annotations.Annotations, len(upstream))
	for _, w := range upstream {
		warnings.Add(errors.Wrapf(w, "warning querying %s", labelsToString(m.labels)))
	}
	return warnings
}

// rewrite label name to be more readable in error output
func rewriteLabelName(s string) string {
	return strings.TrimRight(strings.TrimLeft(s, "_"), "_")
}

// this outputs a more readable error format
func labelsToString(labels []labels.Label) string {
	parts := make([]string, len(labels))
	for pos, l := range labels {
		parts[pos] = rewriteLabelName(l.Name) + " " + l.Value
	}
	return strings.Join(parts, ", ")
}

type addLabelsSeries struct {
	upstream storage.Series
	labels   labels.Labels
}

// Labels returns the complete set of labels. For series it means all labels identifying the series.
func (a *addLabelsSeries) Labels() labels.Labels {
	return a.labels
}

// Iterator returns a new, independent iterator of the data of the series.
func (a *addLabelsSeries) Iterator(i chunkenc.Iterator) chunkenc.Iterator {
	return a.upstream.Iterator(i)
}

// tenantJobsForSearch returns the per-tenant job list and the matchers that
// must propagate to each per-tenant call.
//
// Fast path: when no matcher targets idLabelName (or its retain-prefix
// alias), every tenant ID is in scope; the function returns the ids slice
// verbatim as the job list and the matchers slice verbatim as the filtered
// matchers. This avoids the map allocation FilterValuesByMatchers performs
// to track the survivor set and the follow-on map-to-slice copy in the
// caller — the dominant per-tenant allocation cost observed in the
// federation fan-out benchmark.
//
// Slow path: when at least one matcher targets idLabelName, fall back to
// FilterValuesByMatchers which prunes the survivor set per matcher and
// returns the unrelated matchers under the original label name.
func tenantJobsForSearch(idLabelName string, ids []string, matchers []*labels.Matcher) (jobs []string, filteredMatchers []*labels.Matcher) {
	if !hasIDMatcher(idLabelName, matchers) {
		return ids, matchers
	}

	matchedIDs, fm := FilterValuesByMatchers(idLabelName, ids, matchers...)
	jobs = make([]string, 0, len(matchedIDs))
	for id := range matchedIDs {
		jobs = append(jobs, id)
	}
	return jobs, fm
}

// hasIDMatcher reports whether any matcher targets the federation id label
// (or its retain-prefix alias), i.e. whether the selector scopes the tenant
// set. A selector without one matches every tenant.
func hasIDMatcher(idLabelName string, matchers []*labels.Matcher) bool {
	retainedName := retainExistingPrefix + idLabelName
	for _, m := range matchers {
		if m.Name == idLabelName || m.Name == retainedName {
			return true
		}
	}
	return false
}

// metadataTenantJobs returns the tenants a federated metadata fetch must cover:
// the union, across the OR-ed selector sets, of the tenants each set scopes to.
// A set without an id-label matcher matches every tenant, so if any set is
// unscoped — or there are no sets at all — the result is all ids. Otherwise it
// is the deduped union of each set's id-label-selected tenants, so a search
// scoped to (t2 OR t3) enriches from exactly t2 and t3, never an excluded
// tenant. The result is unsorted; callers that rely on the first-tenant-wins
// tie-break must sort it.
func metadataTenantJobs(idLabelName string, ids []string, matcherSets [][]*labels.Matcher) []string {
	if len(matcherSets) == 0 {
		return ids
	}
	seen := make(map[string]struct{}, len(ids))
	jobs := make([]string, 0, len(ids))
	for _, set := range matcherSets {
		if !hasIDMatcher(idLabelName, set) {
			// This selector can match any tenant, so the union is every tenant.
			return ids
		}
		matchedIDs, _ := FilterValuesByMatchers(idLabelName, ids, set...)
		for id := range matchedIDs {
			if _, ok := seen[id]; !ok {
				seen[id] = struct{}{}
				jobs = append(jobs, id)
			}
		}
	}
	return jobs
}
