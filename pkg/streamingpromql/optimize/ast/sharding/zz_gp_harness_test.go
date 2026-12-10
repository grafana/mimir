// SPDX-License-Identifier: AGPL-3.0-only

// This file holds a generalised group-partitioning prototype and the harness used by the
// zz_gp_case_*_test.go inspection tests. It is not a production test.
//
// Group partitioning splits a query into legs with disjoint values of one label L, plus a
// catch-all leg for values missing from the label metadata snapshot. It is exact when L
// survives, unchanged, from every partitioned selector up to the partitioned subtree's output:
//
//   - Selectors and per-series functions keep L (label_replace/label_join must not write L,
//     histogram_quantile must not partition on le).
//   - Aggregations must keep L in their group key (by (.., L, ..) or without (...) not listing L).
//   - Vector/vector binary operations either partition both sides (the matching must keep L), or
//     partition the side that defines the output labels and replicate the other side in every leg
//     (group_left/group_right "one" side, and/unless right side, one-to-one with L in the match).
//   - A decomposable parent aggregation without L (sum, count, min, max, group, topk, bottomk) is
//     pushed into every leg and re-aggregated on the frontend.
//
// Run with:
//
//	ZZ_FULL=1 go test ./pkg/streamingpromql/optimize/ast/sharding/ -run 'TestZZGPCase' -count=1 -v
package sharding

import (
	"context"
	"fmt"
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
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/remoteexec"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/testutils"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/promqlext"
)

const gpMetricName = "__name__"

// gpCase is one representative query to inspect.
type gpCase struct {
	id, title, query string
	known            []storage.Series // Series present in the label metadata snapshot.
	late             []storage.Series // Series created after the snapshot: only the catch-all leg sees their values.
}

// gpSnapshot simulates the label metadata the query-frontend could fetch before planning.
type gpSnapshot struct{ series []storage.Series }

func (s gpSnapshot) matching(matchers []*labels.Matcher) []labels.Labels {
	var out []labels.Labels
	for _, series := range s.series {
		l := series.Labels()
		ok := true
		for _, m := range matchers {
			if !m.Matches(l.Get(m.Name)) {
				ok = false
				break
			}
		}
		if ok {
			out = append(out, l)
		}
	}
	return out
}

func (s gpSnapshot) labelNames(matchers []*labels.Matcher) []string {
	set := map[string]struct{}{}
	for _, l := range s.matching(matchers) {
		l.Range(func(lbl labels.Label) { set[lbl.Name] = struct{}{} })
	}
	var names []string
	for n := range set {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

func (s gpSnapshot) valueCounts(name string, matchers []*labels.Matcher, into map[string]int) {
	for _, l := range s.matching(matchers) {
		if v := l.Get(name); v != "" {
			into[v]++
		}
	}
}

// gpAnalysis describes whether a subtree can be evaluated per leg when partitioned on L.
type gpAnalysis struct {
	ok         bool
	why        string   // Why not, if !ok.
	constant   bool     // No selectors below this node.
	reduces    bool     // Contains an aggregation that keeps L, or a vector/vector join.
	replicated []string // Subtrees evaluated in full in every leg.
}

func gpFail(format string, args ...any) gpAnalysis {
	return gpAnalysis{why: fmt.Sprintf(format, args...)}
}

func gpMerge(as ...gpAnalysis) gpAnalysis {
	res := gpAnalysis{ok: true, constant: true}
	for _, a := range as {
		res.ok = res.ok && a.ok
		res.constant = res.constant && a.constant
		res.reduces = res.reduces || a.reduces
		res.replicated = append(res.replicated, a.replicated...)
	}
	return res
}

func gpIsConstant(e parser.Expr) bool {
	constant := true
	parser.Inspect(e, func(n parser.Node, _ []parser.Node) error {
		if _, ok := n.(*parser.VectorSelector); ok {
			constant = false
		}
		return nil
	})
	return constant
}

func gpAnalyze(e parser.Expr, L string) gpAnalysis {
	switch n := e.(type) {
	case *parser.NumberLiteral, *parser.StringLiteral:
		return gpAnalysis{ok: true, constant: true}
	case *parser.ParenExpr:
		return gpAnalyze(n.Expr, L)
	case *parser.UnaryExpr:
		return gpAnalyze(n.Expr, L)
	case *parser.StepInvariantExpr:
		return gpAnalyze(n.Expr, L)
	case *parser.SubqueryExpr:
		return gpAnalyze(n.Expr, L)
	case *parser.MatrixSelector:
		return gpAnalyze(n.VectorSelector, L)
	case *parser.VectorSelector:
		if L == gpMetricName {
			return gpFail("cannot partition on %s", gpMetricName)
		}
		return gpAnalysis{ok: true}
	case *parser.Call:
		return gpAnalyzeCall(n, L)
	case *parser.AggregateExpr:
		return gpAnalyzeAggregation(n, L)
	case *parser.BinaryExpr:
		a, _, _ := gpBinary(n, L)
		return a
	}
	return gpFail("unsupported expression %T", e)
}

func gpAnalyzeCall(n *parser.Call, L string) gpAnalysis {
	switch n.Func.Name {
	case "label_replace", "label_join":
		if dst, ok := n.Args[1].(*parser.StringLiteral); ok && dst.Val == L {
			return gpFail("%s writes %s", n.Func.Name, L)
		}
	case "histogram_quantile", "histogram_fraction":
		if L == "le" {
			return gpFail("%s consumes le", n.Func.Name)
		}
	case "absent", "absent_over_time", "scalar", "vector", "time", "info", "sort", "sort_desc", "sort_by_label", "sort_by_label_desc":
		return gpFail("function %s is not supported by the prototype", n.Func.Name)
	}
	parts := []gpAnalysis{{ok: true, constant: true}}
	for _, arg := range n.Args {
		if t := arg.Type(); t == parser.ValueTypeScalar || t == parser.ValueTypeString {
			if !gpIsConstant(arg) {
				return gpFail("non-constant scalar argument to %s", n.Func.Name)
			}
			continue
		}
		a := gpAnalyze(arg, L)
		if !a.ok {
			return a
		}
		parts = append(parts, a)
	}
	return gpMerge(parts...)
}

func gpKeeps(n *parser.AggregateExpr, L string) bool {
	if n.Without {
		return !slices.Contains(n.Grouping, L)
	}
	return slices.Contains(n.Grouping, L)
}

func gpAggName(n *parser.AggregateExpr) string {
	switch {
	case n.Without:
		return fmt.Sprintf("%s without (%s)", n.Op, strings.Join(n.Grouping, ", "))
	case len(n.Grouping) > 0:
		return fmt.Sprintf("%s by (%s)", n.Op, strings.Join(n.Grouping, ", "))
	}
	return n.Op.String()
}

func gpAnalyzeAggregation(n *parser.AggregateExpr, L string) gpAnalysis {
	if n.Param != nil && !gpIsConstant(n.Param) {
		return gpFail("non-constant parameter to %s", n.Op)
	}
	if s, ok := n.Param.(*parser.StringLiteral); ok && n.Op == parser.COUNT_VALUES && s.Val == L {
		return gpFail("count_values writes %s", L)
	}
	inner := gpAnalyze(n.Expr, L)
	if !inner.ok {
		return inner
	}
	if !gpKeeps(n, L) {
		return gpFail("%s drops %s", gpAggName(n), L)
	}
	inner.reduces = true
	return inner
}

// gpBinary analyses a binary operation and returns which sides get the partition matcher.
func gpBinary(n *parser.BinaryExpr, L string) (gpAnalysis, bool, bool) {
	lhs, rhs := gpAnalyze(n.LHS, L), gpAnalyze(n.RHS, L)
	lConst, rConst := gpIsConstant(n.LHS), gpIsConstant(n.RHS)
	switch {
	case lConst && rConst:
		return gpAnalysis{ok: true, constant: true}, true, true
	case lConst:
		return rhs, true, true
	case rConst:
		return lhs, true, true
	}
	if n.LHS.Type() == parser.ValueTypeScalar || n.RHS.Type() == parser.ValueTypeScalar {
		return gpFail("non-constant scalar operand"), false, false
	}

	vm := n.VectorMatching
	keeps := vm.On == slices.Contains(vm.MatchingLabels, L) // on(..L..), or ignoring(...) without L.
	if slices.Contains(vm.Include, L) {
		return gpFail("group modifier copies %s from the other side", L), false, false
	}
	both := lhs.ok && rhs.ok && keeps
	join := gpAnalysis{ok: true, constant: true, reduces: true}
	replicate := func(a gpAnalysis, other parser.Expr) gpAnalysis {
		a = gpMerge(join, a)
		a.replicated = append(a.replicated, other.String())
		return a
	}

	switch {
	case n.Op == parser.LOR:
		if !both {
			return gpFail("or needs both sides partitioned on %s", L), false, false
		}
		return gpMerge(join, lhs, rhs), true, true
	case n.Op == parser.LAND || n.Op == parser.LUNLESS || vm.Card == parser.CardManyToOne:
		if !lhs.ok {
			return lhs, false, false
		}
		if both {
			return gpMerge(join, lhs, rhs), true, true
		}
		return replicate(lhs, n.RHS), true, false
	case vm.Card == parser.CardOneToMany:
		if !rhs.ok {
			return rhs, false, false
		}
		if both {
			return gpMerge(join, lhs, rhs), true, true
		}
		return replicate(rhs, n.LHS), false, true
	}
	// One-to-one.
	if !keeps {
		return gpFail("one-to-one matching drops %s from the result", L), false, false
	}
	switch {
	case both:
		return gpMerge(join, lhs, rhs), true, true
	case lhs.ok:
		return replicate(lhs, n.RHS), true, false
	case rhs.ok:
		return replicate(rhs, n.LHS), false, true
	}
	return lhs, false, false
}

// gpApply adds m to every partitioned selector below e, and calls visit for each of them.
func gpApply(e parser.Expr, L string, m *labels.Matcher, visit func(*parser.VectorSelector)) {
	switch n := e.(type) {
	case *parser.VectorSelector:
		if m != nil {
			n.LabelMatchers = append(n.LabelMatchers, m)
		}
		if visit != nil {
			visit(n)
		}
	case *parser.MatrixSelector:
		gpApply(n.VectorSelector, L, m, visit)
	case *parser.BinaryExpr:
		_, l, r := gpBinary(n, L)
		if l {
			gpApply(n.LHS, L, m, visit)
		}
		if r {
			gpApply(n.RHS, L, m, visit)
		}
	default:
		for _, c := range gpChildren(e) {
			gpApply(*c, L, m, visit)
		}
	}
}

func gpChildren(e parser.Expr) []*parser.Expr {
	switch n := e.(type) {
	case *parser.ParenExpr:
		return []*parser.Expr{&n.Expr}
	case *parser.UnaryExpr:
		return []*parser.Expr{&n.Expr}
	case *parser.StepInvariantExpr:
		return []*parser.Expr{&n.Expr}
	case *parser.SubqueryExpr:
		return []*parser.Expr{&n.Expr}
	case *parser.AggregateExpr:
		return []*parser.Expr{&n.Expr}
	case *parser.BinaryExpr:
		return []*parser.Expr{&n.LHS, &n.RHS}
	case *parser.Call:
		out := make([]*parser.Expr, len(n.Args))
		for i := range n.Args {
			out[i] = &n.Args[i]
		}
		return out
	}
	return nil
}

func gpDecomposable(n *parser.AggregateExpr) bool {
	switch n.Op {
	case parser.SUM, parser.COUNT, parser.MIN, parser.MAX, parser.GROUP, parser.TOPK, parser.BOTTOMK:
		return n.Param == nil || gpIsConstant(n.Param)
	}
	return false
}

func gpReaggregate(op parser.ItemType) parser.ItemType {
	if op == parser.COUNT {
		return parser.SUM
	}
	return op
}

// gpTarget is a maximal subtree evaluated per leg.
type gpTarget struct {
	expr     parser.Expr           // Subtree evaluated per leg.
	pushed   *parser.AggregateExpr // Decomposable parent pushed into every leg, or nil.
	depth    int
	analysis gpAnalysis
}

// gpWalk finds the maximal partitionable subtrees top-down and replaces each with onTarget's result.
func gpWalk(e parser.Expr, L string, depth int, onTarget func(gpTarget) parser.Expr) parser.Expr {
	if e.Type() == parser.ValueTypeVector {
		if a := gpAnalyze(e, L); a.ok && a.reduces {
			return onTarget(gpTarget{expr: e, depth: depth, analysis: a})
		}
		if agg, ok := e.(*parser.AggregateExpr); ok && gpDecomposable(agg) {
			if a := gpAnalyze(agg.Expr, L); a.ok && a.reduces {
				return onTarget(gpTarget{expr: agg.Expr, pushed: agg, depth: depth, analysis: a})
			}
		}
	}
	for _, c := range gpChildren(e) {
		*c = gpWalk(*c, L, depth+1, onTarget)
	}
	return e
}

func gpTargets(e parser.Expr, L string) []gpTarget {
	var out []gpTarget
	gpWalk(e, L, 0, func(tg gpTarget) parser.Expr {
		out = append(out, tg)
		if tg.pushed != nil {
			return tg.pushed
		}
		return tg.expr
	})
	return out
}

type gpChoice struct {
	label   string
	counts  map[string]int
	targets []gpTarget
}

// gpPass is the generalised group-partitioning prototype AST pass.
type gpPass struct {
	snap   gpSnapshot
	report func(format string, args ...any)
}

func (p *gpPass) Name() string { return "Group partitioning (generalised prototype)" }

func (p *gpPass) log(format string, args ...any) {
	if p.report != nil {
		p.report(format, args...)
	}
}

func (p *gpPass) choose(expr parser.Expr) (gpChoice, bool) {
	var selectors []*parser.VectorSelector
	parser.Inspect(expr, func(n parser.Node, _ []parser.Node) error {
		if vs, ok := n.(*parser.VectorSelector); ok {
			selectors = append(selectors, vs)
		}
		return nil
	})
	set := map[string]struct{}{}
	for _, vs := range selectors {
		for _, n := range p.snap.labelNames(vs.LabelMatchers) {
			if n != gpMetricName {
				set[n] = struct{}{}
			}
		}
	}
	var candidates []string
	for n := range set {
		candidates = append(candidates, n)
	}
	sort.Strings(candidates)

	var best gpChoice
	bestDepth := -1
	for _, L := range candidates {
		targets := gpTargets(expr, L)
		counts := map[string]int{}
		if len(targets) == 0 {
			for _, vs := range selectors {
				p.snap.valueCounts(L, vs.LabelMatchers, counts)
			}
			why := gpAnalyze(expr, L).why
			if why == "" {
				why = "no aggregation or join that keeps it"
			}
			p.log("candidate %-26q values=%-4d rejected: %s", L, len(counts), why)
			continue
		}
		for _, tg := range targets {
			gpApply(tg.expr, L, nil, func(vs *parser.VectorSelector) { p.snap.valueCounts(L, vs.LabelMatchers, counts) })
		}
		if len(counts) < zzK {
			p.log("candidate %-26q values=%-4d rejected: fewer values than the %d partitions", L, len(counts), zzK)
			continue
		}
		depth := targets[0].depth
		for _, tg := range targets {
			depth = min(depth, tg.depth)
		}
		p.log("candidate %-26q values=%-4d usable: %d subtree(s), shallowest at depth %d", L, len(counts), len(targets), depth)
		if bestDepth == -1 || depth < bestDepth || (depth == bestDepth && len(counts) > len(best.counts)) {
			best, bestDepth = gpChoice{label: L, counts: counts, targets: targets}, depth
		}
	}
	return best, bestDepth != -1
}

func (p *gpPass) Apply(_ context.Context, expr parser.Expr, _ *planning.QueryParameters) (parser.Expr, error) {
	choice, ok := p.choose(expr)
	if !ok {
		return expr, nil
	}
	buckets, all, loads := zzPartition(choice.counts, zzK)
	p.log("chosen partition label %q: bucket series loads=%v, catch-all regexp=%d bytes", choice.label, loads, len(all))

	var err error
	rewritten := gpWalk(expr, choice.label, 0, func(tg gpTarget) parser.Expr {
		base := tg.expr
		if tg.pushed != nil {
			base = tg.pushed
			p.log("pushed into every leg and re-aggregated on the frontend: %s -> %s", gpAggName(tg.pushed), gpReaggregate(tg.pushed.Op))
		}
		for _, r := range tg.analysis.replicated {
			p.log("replicated in every leg (evaluated %d times): %s", zzK+1, r)
		}
		mk := func(t labels.MatchType, v string) parser.Expr {
			leg, e := promqlext.NewPromQLParser().ParseExpr(base.String())
			if e != nil {
				err = e
				return base
			}
			m, e := labels.NewMatcher(t, choice.label, v)
			if e != nil {
				err = e
				return base
			}
			inner := leg
			if tg.pushed != nil {
				inner = leg.(*parser.AggregateExpr).Expr
			}
			gpApply(inner, choice.label, m, nil)
			return leg
		}
		var legs parser.Expressions
		for _, b := range buckets {
			legs = append(legs, mk(labels.MatchRegexp, b))
		}
		legs = append(legs, mk(labels.MatchNotRegexp, all))
		concat := &parser.Call{Func: ConcatFunction, Args: legs}
		if tg.pushed == nil {
			return concat
		}
		return &parser.AggregateExpr{Op: gpReaggregate(tg.pushed.Op), Param: tg.pushed.Param, Grouping: tg.pushed.Grouping, Without: tg.pushed.Without, Expr: concat}
	})
	return rewritten, err
}

// Synthetic data helpers.

func gpLabels(kv ...string) labels.Labels { return labels.FromStrings(kv...) }

func gpCounter(l labels.Labels, perStep float64) storage.Series {
	return testdatagen.NewSeries(l, zzFrom, zzEnd, 30*time.Second, testdatagen.Factor(perStep))
}

func gpGauge(l labels.Labels, v float64) storage.Series {
	return testdatagen.NewSeries(l, zzFrom, zzEnd, 30*time.Second, func(int64) float64 { return v })
}

func gpWave(l labels.Labels, seed int64, period int64) storage.Series {
	return testdatagen.NewSeries(l, zzFrom, zzEnd, 30*time.Second, func(ts int64) float64 { return float64((ts/30000 + seed) % period) })
}

func gpNativeHistogram(l labels.Labels, perStep float64) storage.Series {
	return testdatagen.NewNativeHistogramSeries(l, zzFrom, zzEnd, 30*time.Second, testdatagen.Factor(perStep))
}

// Harness.

func gpExec(t *testing.T, ctx context.Context, eng promql.QueryEngine, q storage.Queryable, expr string) *promql.Result {
	query, err := eng.NewInstantQuery(ctx, q, nil, expr, zzEnd)
	require.NoError(t, err)
	t.Cleanup(query.Close)
	res := query.Exec(ctx)
	require.NoError(t, res.Err, expr)
	return res
}

func gpSeriesCount(res *promql.Result) int {
	switch v := res.Value.(type) {
	case promql.Vector:
		return len(v)
	case promql.Matrix:
		return len(v)
	}
	return 1
}

type gpConcat struct {
	legs           []parser.Expr
	insideSubquery bool
}

// gpOutermostConcats returns every __sharded_concat__ that is not nested inside another one.
func gpOutermostConcats(expr parser.Expr) []gpConcat {
	var out []gpConcat
	parser.Inspect(expr, func(n parser.Node, path []parser.Node) error {
		c, ok := n.(*parser.Call)
		if !ok || c.Func.Name != ConcatFunction.Name {
			return nil
		}
		inSubquery := false
		for _, p := range path {
			if pc, ok := p.(*parser.Call); ok && pc.Func.Name == ConcatFunction.Name {
				return nil
			}
			if _, ok := p.(*parser.SubqueryExpr); ok {
				inSubquery = true
			}
		}
		out = append(out, gpConcat{legs: c.Args, insideSubquery: inSubquery})
		return nil
	})
	return out
}

func gpPrintConcats(t *testing.T, ctx context.Context, eng promql.QueryEngine, q storage.Queryable, concats []gpConcat) {
	grand := 0
	for i, c := range concats {
		per, total := zzCountSeries(t, ctx, eng, q, c.legs)
		grand += total
		note := ""
		if c.insideSubquery {
			note = " (inside a subquery: this is per subquery step)"
		}
		fmt.Printf("  concat %d: series sent to the frontend per leg=%v total=%d%s\n", i, per, total, note)
	}
	fmt.Printf("  total series sent to the frontend: %d\n", grand)
}

func gpRun(t *testing.T, c gpCase) {
	all := append(slices.Clone(c.known), c.late...)
	queryable := testdatagen.StorageSeriesQueryable(all)
	ctx := user.InjectOrgID(t.Context(), "tenant-1")
	unsharded, _ := createEngine(t, 0)
	params := &planning.QueryParameters{TimeRange: types.NewInstantQueryTimeRange(zzEnd), LookbackDelta: streamingpromql.DefaultLookbackDelta, OriginalExpression: c.query}

	fmt.Printf("\n\n################################ %s: %s ################################\n", c.id, c.title)
	fmt.Printf("query: %s\n", c.query)
	expected := gpExec(t, ctx, unsharded, queryable, c.query)
	fmt.Printf("data: %d synthetic series (%d created after the metadata snapshot)\n", len(all), len(c.late))
	fmt.Printf("unsharded result: %s with %d series\n", expected.Value.Type(), gpSeriesCount(expected))

	hashExpr, err := NewOptimizationPass(&mockLimits{totalShards: zzK}, 0, nil, prometheus.NewPedanticRegistry(), log.NewNopLogger()).Apply(ctx, zzParse(t, c.query), params)
	require.NoError(t, err)
	if concats := gpOutermostConcats(hashExpr); len(concats) == 0 {
		fmt.Printf("\nTODAY (hash sharding, %d shards): not sharded; the query is evaluated as a whole and returns %d series\n", zzK, gpSeriesCount(expected))
	} else {
		fmt.Printf("\nTODAY (hash sharding, %d shards): AST after sharding:\n%s\n", zzK, zzTruncate(parser.Prettify(hashExpr)))
		gpPrintConcats(t, ctx, unsharded, queryable, concats)
	}

	fmt.Printf("\nPARTITIONING:\n")
	pass := &gpPass{snap: gpSnapshot{series: c.known}, report: func(f string, a ...any) { fmt.Printf("  "+f+"\n", a...) }}
	rewritten, err := pass.Apply(ctx, zzParse(t, c.query), params)
	require.NoError(t, err)
	if _, ok := (&gpPass{snap: gpSnapshot{series: c.known}}).choose(zzParse(t, c.query)); !ok {
		fmt.Printf("  NOT APPLICABLE: no label can partition this query\n")
		return
	}
	fmt.Printf("\nAST after partitioning:\n%s\n\n", zzTruncate(parser.Prettify(rewritten)))
	gpPrintConcats(t, ctx, unsharded, queryable, gpOutermostConcats(rewritten))

	planner := zzNewPlanner(t, &gpPass{snap: gpSnapshot{series: c.known}})
	eng, err := streamingpromql.NewEngine(streamingpromql.NewTestEngineOpts(), stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)
	actual := gpExec(t, ctx, eng, queryable, c.query)
	testutils.RequireEqualResults(t, c.query, expected, actual, false)
	fmt.Printf("\nend-to-end result (%d series) == unsharded: OK\n", gpSeriesCount(actual))

	planner = zzNewPlanner(t, &gpPass{snap: gpSnapshot{series: c.known}})
	planner.RegisterQueryPlanOptimizationPass(remoteexec.NewOptimizationPass())
	plan, err := planner.NewQueryPlan(ctx, c.query, types.NewInstantQueryTimeRange(zzEnd), streamingpromql.DefaultLookbackDelta, false, nil, streamingpromql.NoopPlanningObserver{})
	require.NoError(t, err)
	fmt.Printf("\nPlan with remote execution:\n%s\n", zzTruncate(plan.String()))
}
