// SPDX-License-Identifier: AGPL-3.0-only

// This file is an inspection prototype, not a production test. It explores "group partitioning":
// splitting a high-cardinality by/without aggregation into legs with disjoint values of one
// group-key label, so that each querier computes final groups and the query-frontend only has
// to concatenate them.
//
// Run with:
//
//	go test ./pkg/streamingpromql/optimize/ast/sharding/ -run 'TestZZGroupPartition' -count=1 -v
//
// All data is synthetic.
package sharding

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/frontend/querymiddleware/testdatagen"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/remoteexec"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/testutils"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/promqlext"
)

const (
	zzPods          = 300
	zzStalePodsFrom = 290 // Pods >= this index are missing from the metadata snapshot ("created after the lookup").
	zzK             = 4   // Number of partition legs (plus one catch-all leg), and number of hash shards.
	zzQuery         = `count(count without (component) (foo_bucket{cluster="c1"}))`
	zzInnerQuery    = `count without (component) (foo_bucket{cluster="c1"})`
)

var zzFrom = time.Unix(0, 0)
var zzEnd = zzFrom.Add(30 * time.Minute)

// zzSeries returns synthetic histogram buckets: 2 clusters x 300 pods x 3 components x 5 le,
// plus a few series without the pod label.
func zzSeries() []storage.Series {
	var out []storage.Series
	add := func(l labels.Labels, v float64) {
		out = append(out, testdatagen.NewSeries(l, zzFrom, zzEnd, 30*time.Second, testdatagen.ArithmeticSequence(v)))
	}
	for _, cl := range []string{"c1", "c2"} {
		for p := range zzPods {
			for c := range 3 {
				for _, le := range []string{"0.1", "1", "10", "100", "+Inf"} {
					add(labels.FromStrings("__name__", "foo_bucket", "cluster", cl, "pod", fmt.Sprintf("pod-%03d", p),
						"component", fmt.Sprintf("comp-%d", c), "le", le), float64(p+c+1))
				}
			}
		}
	}
	for c := range 3 {
		for _, le := range []string{"1", "+Inf"} {
			add(labels.FromStrings("__name__", "foo_bucket", "cluster", "c1", "component", fmt.Sprintf("comp-%d", c), "le", le), 1)
		}
	}
	return out
}

// zzMetadata simulates the label metadata the query-frontend could fetch before planning, for example
// from /api/v1/cardinality/label_values (value -> series count). The snapshot is deliberately stale.
type zzMetadata struct{ series []storage.Series }

func (m zzMetadata) matching(matchers []*labels.Matcher) []labels.Labels {
	var out []labels.Labels
	for _, s := range m.series {
		l := s.Labels()
		ok := true
		for _, mt := range matchers {
			if !mt.Matches(l.Get(mt.Name)) {
				ok = false
				break
			}
		}
		var idx int
		if _, err := fmt.Sscanf(l.Get("pod"), "pod-%d", &idx); err == nil && idx >= zzStalePodsFrom {
			ok = false
		}
		if ok {
			out = append(out, l)
		}
	}
	return out
}

func (m zzMetadata) LabelNames(matchers []*labels.Matcher) []string {
	set := map[string]struct{}{}
	for _, l := range m.matching(matchers) {
		l.Range(func(lbl labels.Label) { set[lbl.Name] = struct{}{} })
	}
	var names []string
	for n := range set {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

func (m zzMetadata) LabelValueCounts(name string, matchers []*labels.Matcher) map[string]int {
	counts := map[string]int{}
	for _, l := range m.matching(matchers) {
		if v := l.Get(name); v != "" {
			counts[v]++
		}
	}
	return counts
}

type zzPrefixGroup struct {
	pattern string // Regexp fragment: QuoteMeta(prefix)+".*" or QuoteMeta(exact value).
	load    int
}

// zzPrefixGroups splits the values sharing prefix into prefix-free groups whose load is at most target.
func zzPrefixGroups(values []string, counts map[string]int, prefix string, target int) []zzPrefixGroup {
	load := 0
	for _, v := range values {
		load += counts[v]
	}
	if load <= target {
		return []zzPrefixGroup{{pattern: regexp.QuoteMeta(prefix) + ".*", load: load}}
	}
	var out []zzPrefixGroup
	children := map[string][]string{}
	var childKeys []string
	for _, v := range values {
		if len(v) == len(prefix) {
			out = append(out, zzPrefixGroup{pattern: regexp.QuoteMeta(v), load: counts[v]})
			continue
		}
		key := v[:len(prefix)+1]
		if _, ok := children[key]; !ok {
			childKeys = append(childKeys, key)
		}
		children[key] = append(children[key], v)
	}
	for _, key := range childKeys {
		out = append(out, zzPrefixGroups(children[key], counts, key, target)...)
	}
	return out
}

// zzPartition returns one regexp per bucket, the catch-all (negated) regexp and the bucket series loads.
// Prefix groups are assigned to buckets longest-processing-time-first to balance series counts.
func zzPartition(counts map[string]int, k int) (buckets []string, all string, loads []int) {
	total := 0
	values := make([]string, 0, len(counts))
	for v, c := range counts {
		total += c
		values = append(values, v)
	}
	sort.Strings(values)
	items := zzPrefixGroups(values, counts, "", max(1, total/(4*k)))
	sort.Slice(items, func(i, j int) bool {
		if items[i].load != items[j].load {
			return items[i].load > items[j].load
		}
		return items[i].pattern < items[j].pattern
	})
	parts := make([][]string, k)
	loads = make([]int, k)
	var allParts []string
	for _, it := range items {
		lightest := slices.Index(loads, slices.Min(loads))
		parts[lightest] = append(parts[lightest], it.pattern)
		loads[lightest] += it.load
		allParts = append(allParts, it.pattern)
	}
	for _, p := range parts {
		sort.Strings(p)
		buckets = append(buckets, strings.Join(p, "|"))
	}
	sort.Strings(allParts)
	return buckets, strings.Join(allParts, "|"), loads
}

// zzNestedPartitionPass is a prototype AST pass for outer(inner by/without (...) (selector)) where outer
// has no parameter. It picks the inner group-key label with the most known values and splits the inner
// aggregation into legs with disjoint values of that label, plus a catch-all leg.
//
// pushOuter=false: outer stays on the frontend over the concat of partitioned inner legs.
// pushOuter=true:  outer is pushed into every leg and re-aggregated on the frontend (count -> sum),
// which is exact because inner groups are disjoint across legs.
//
// The prototype does not check that the partition label survives up to the inner aggregation.
type zzNestedPartitionPass struct {
	md        zzMetadata
	pushOuter bool
	report    func(format string, args ...any)
}

func (p *zzNestedPartitionPass) Name() string { return "Nested group partitioning (prototype)" }

func (p *zzNestedPartitionPass) Apply(_ context.Context, expr parser.Expr, _ *planning.QueryParameters) (parser.Expr, error) {
	outer, ok := expr.(*parser.AggregateExpr)
	if !ok || outer.Param != nil {
		return expr, nil
	}
	inner, ok := outer.Expr.(*parser.AggregateExpr)
	if !ok || (!inner.Without && len(inner.Grouping) == 0) {
		return expr, nil
	}
	vs, ok := inner.Expr.(*parser.VectorSelector)
	if !ok {
		return expr, nil
	}
	report := p.report
	if report == nil {
		report = func(string, ...any) {}
	}

	var candidates []string
	if inner.Without {
		for _, n := range p.md.LabelNames(vs.LabelMatchers) {
			if n != "__name__" && !slices.Contains(inner.Grouping, n) {
				candidates = append(candidates, n)
			}
		}
	} else {
		candidates = inner.Grouping
	}
	var partitionLabel string
	var counts map[string]int
	for _, c := range candidates {
		cc := p.md.LabelValueCounts(c, vs.LabelMatchers)
		report("candidate %q: %d distinct values", c, len(cc))
		if len(cc) > len(counts) {
			partitionLabel, counts = c, cc
		}
	}
	buckets, all, loads := zzPartition(counts, zzK)
	report("chosen partition label %q, bucket series loads=%v, catch-all regexp=%d bytes", partitionLabel, loads, len(all))

	mk := func(t labels.MatchType, v string) (parser.Expr, error) {
		leg, err := promqlext.NewPromQLParser().ParseExpr(inner.String())
		if err != nil {
			return nil, err
		}
		m, err := labels.NewMatcher(t, partitionLabel, v)
		if err != nil {
			return nil, err
		}
		sel := leg.(*parser.AggregateExpr).Expr.(*parser.VectorSelector)
		sel.LabelMatchers = append(sel.LabelMatchers, m)
		if p.pushOuter {
			leg = &parser.AggregateExpr{Op: outer.Op, Expr: leg, Grouping: outer.Grouping, Without: outer.Without}
		}
		return leg, nil
	}
	var legs []parser.Expr
	for _, b := range buckets {
		leg, err := mk(labels.MatchRegexp, b)
		if err != nil {
			return nil, err
		}
		legs = append(legs, leg)
	}
	leg, err := mk(labels.MatchNotRegexp, all)
	if err != nil {
		return nil, err
	}
	legs = append(legs, leg)
	concat := &parser.Call{Func: ConcatFunction, Args: legs}

	op := outer.Op
	if p.pushOuter {
		reagg := map[parser.ItemType]parser.ItemType{parser.COUNT: parser.SUM, parser.SUM: parser.SUM, parser.MAX: parser.MAX, parser.MIN: parser.MIN}
		if r, ok := reagg[op]; ok {
			op = r
		}
	}
	return &parser.AggregateExpr{Op: op, Expr: concat, Grouping: outer.Grouping, Without: outer.Without}, nil
}

// zzRecordingPass records the AST after the wrapped pass ran, because some passes mutate the AST in place.
type zzRecordingPass struct {
	inner optimize.ASTOptimizationPass
	out   *string
}

func (r *zzRecordingPass) Name() string { return r.inner.Name() }

func (r *zzRecordingPass) Apply(ctx context.Context, expr parser.Expr, params *planning.QueryParameters) (parser.Expr, error) {
	res, err := r.inner.Apply(ctx, expr, params)
	if err == nil {
		*r.out = res.String()
	}
	return res, err
}

func zzInstant(t *testing.T, ctx context.Context, eng promql.QueryEngine, q storage.Queryable, expr string) promql.Vector {
	query, err := eng.NewInstantQuery(ctx, q, nil, expr, zzEnd)
	require.NoError(t, err)
	t.Cleanup(query.Close)
	res := query.Exec(ctx)
	require.NoError(t, res.Err, expr)
	return res.Value.(promql.Vector)
}

func zzParse(t *testing.T, s string) parser.Expr {
	e, err := promqlext.NewPromQLParser().ParseExpr(s)
	require.NoError(t, err)
	return e
}

// zzTruncate shortens long regexps for readability. Set ZZ_FULL=1 to print them in full.
func zzTruncate(s string) string {
	if os.Getenv("ZZ_FULL") == "1" {
		return s
	}
	return regexp.MustCompile(`"([^"]{22})[^"]+"`).ReplaceAllString(s, `"$1…"`)
}

// zzConcats returns the arguments of every __sharded_concat__ in expr, outermost first.
func zzConcats(expr parser.Expr) [][]parser.Expr {
	var out [][]parser.Expr
	parser.Inspect(expr, func(n parser.Node, _ []parser.Node) error {
		if c, ok := n.(*parser.Call); ok && c.Func.Name == ConcatFunction.Name {
			out = append(out, c.Args)
		}
		return nil
	})
	return out
}

// zzCountSeries evaluates each leg with the unsharded engine and returns the series count per leg and in total.
func zzCountSeries(t *testing.T, ctx context.Context, eng promql.QueryEngine, q storage.Queryable, legs []parser.Expr) ([]int, int) {
	var per []int
	total := 0
	for _, leg := range legs {
		n := len(zzInstant(t, ctx, eng, q, leg.String()))
		per = append(per, n)
		total += n
	}
	return per, total
}

func zzNewPlanner(t *testing.T, passes ...optimize.ASTOptimizationPass) *streamingpromql.QueryPlanner {
	planner, err := streamingpromql.NewQueryPlanner(streamingpromql.NewTestEngineOpts(), streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	for _, p := range passes {
		planner.RegisterASTOptimizationPass(p)
	}
	return planner
}

func zzRequireSameResult(t *testing.T, ctx context.Context, planner *streamingpromql.QueryPlanner, q storage.Queryable, expected promql.Vector) {
	eng, err := streamingpromql.NewEngine(streamingpromql.NewTestEngineOpts(), stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)
	actual := zzInstant(t, ctx, eng, q, zzQuery)
	testutils.RequireEqualResults(t, zzQuery, &promql.Result{Value: expected}, &promql.Result{Value: actual}, false)
	fmt.Printf("end-to-end result %v == unsharded: OK\n", actual)
}

func zzPrintPlan(t *testing.T, ctx context.Context, planner *streamingpromql.QueryPlanner) {
	planner.RegisterQueryPlanOptimizationPass(remoteexec.NewOptimizationPass())
	plan, err := planner.NewQueryPlan(ctx, zzQuery, types.NewInstantQueryTimeRange(zzEnd), streamingpromql.DefaultLookbackDelta, false, nil, streamingpromql.NoopPlanningObserver{})
	require.NoError(t, err)
	fmt.Printf("\nPlan with remote execution:\n%s\n", zzTruncate(plan.String()))
}

// TestZZGroupPartitionNestedCount runs the partitioning pass alone (hash sharding disabled) and
// compares what reaches the frontend with today's hash sharding.
func TestZZGroupPartitionNestedCount(t *testing.T) {
	series := zzSeries()
	queryable := testdatagen.StorageSeriesQueryable(series)
	md := zzMetadata{series: series}
	ctx := user.InjectOrgID(t.Context(), "tenant-1")
	unsharded, _ := createEngine(t, 0)
	params := &planning.QueryParameters{TimeRange: types.NewInstantQueryTimeRange(zzEnd), LookbackDelta: streamingpromql.DefaultLookbackDelta, OriginalExpression: zzQuery}

	expected := zzInstant(t, ctx, unsharded, queryable, zzQuery)
	fmt.Printf("\nDATA: %d series. %s (unsharded) = %v\n", len(series), zzQuery, expected)
	fmt.Printf("inner groups: %d\n", len(zzInstant(t, ctx, unsharded, queryable, zzInnerQuery)))

	hashExpr, err := NewOptimizationPass(&mockLimits{totalShards: zzK}, 0, nil, prometheus.NewPedanticRegistry(), log.NewNopLogger()).Apply(ctx, zzParse(t, zzQuery), params)
	require.NoError(t, err)
	per, total := zzCountSeries(t, ctx, unsharded, queryable, zzConcats(hashExpr)[0])
	fmt.Printf("\nTODAY (hash sharding): series sent to the frontend per leg=%v total=%d\n", per, total)

	for _, push := range []bool{false, true} {
		fmt.Printf("\n==================== pushOuter=%v, hash sharding disabled ====================\n", push)
		pass := &zzNestedPartitionPass{md: md, pushOuter: push, report: func(f string, a ...any) { fmt.Printf("  "+f+"\n", a...) }}
		rewritten, err := pass.Apply(ctx, zzParse(t, zzQuery), params)
		require.NoError(t, err)
		fmt.Printf("\nAST after rewrite:\n%s\n", zzTruncate(parser.Prettify(rewritten)))

		per, total := zzCountSeries(t, ctx, unsharded, queryable, zzConcats(rewritten)[0])
		fmt.Printf("\nseries sent to the frontend per leg (last=catch-all)=%v total=%d\n", per, total)

		zzRequireSameResult(t, ctx, zzNewPlanner(t, &zzNestedPartitionPass{md: md, pushOuter: push}), queryable, expected)
		zzPrintPlan(t, ctx, zzNewPlanner(t, &zzNestedPartitionPass{md: md, pushOuter: push}))
	}
}

// TestZZGroupPartitionNestedCountWithSharding runs the partitioning pass followed by the real hash
// sharding pass, in the order the query-frontend runs AST passes.
func TestZZGroupPartitionNestedCountWithSharding(t *testing.T) {
	series := zzSeries()
	queryable := testdatagen.StorageSeriesQueryable(series)
	md := zzMetadata{series: series}
	ctx := user.InjectOrgID(t.Context(), "tenant-1")
	unsharded, _ := createEngine(t, 0)
	expected := zzInstant(t, ctx, unsharded, queryable, zzQuery)
	fmt.Printf("\nDATA: %d series. unsharded result = %v\n", len(series), expected)

	for _, push := range []bool{false, true} {
		fmt.Printf("\n==================== pushOuter=%v, partitioning THEN hash sharding (%d shards) ====================\n", push, zzK)
		var afterPartition, afterSharding string
		newPlanner := func() *streamingpromql.QueryPlanner {
			return zzNewPlanner(t,
				&zzRecordingPass{inner: &zzNestedPartitionPass{md: md, pushOuter: push}, out: &afterPartition},
				&zzRecordingPass{inner: NewOptimizationPass(&mockLimits{totalShards: zzK}, 0, nil, prometheus.NewPedanticRegistry(), log.NewNopLogger()), out: &afterSharding},
			)
		}

		zzRequireSameResult(t, ctx, newPlanner(), queryable, expected)

		finalExpr := zzParse(t, afterSharding)
		fmt.Printf("\nAST after partitioning:\n%s\n", zzTruncate(parser.Prettify(zzParse(t, afterPartition))))
		fmt.Printf("\nAST after hash sharding:\n%s\n", zzTruncate(parser.Prettify(finalExpr)))

		// The remote execution pass only wraps the legs of the outermost concat, so nested hash-shard
		// concats are evaluated inside the querier.
		concats := zzConcats(finalExpr)
		per, total := zzCountSeries(t, ctx, unsharded, queryable, concats[0])
		fmt.Printf("\nOUTER concat legs (= RemoteExecutionGroups, querier -> frontend)=%d series per leg=%v total=%d\n", len(concats[0]), per, total)
		var innerLegs []parser.Expr
		for _, c := range concats[1:] {
			innerLegs = append(innerLegs, c...)
		}
		per, total = zzCountSeries(t, ctx, unsharded, queryable, innerLegs)
		fmt.Printf("INNER hash-shard legs (evaluated inside the querier)=%d series per leg=%v total=%d\n", len(innerLegs), per, total)

		zzPrintPlan(t, ctx, newPlanner())
	}
}
