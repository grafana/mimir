// SPDX-License-Identifier: AGPL-3.0-only

// Package grouppartition is an inspection prototype, not production code. It is shared by the
// in-process inspection tests in this package and by the end-to-end correctness test in the
// integration package.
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
package grouppartition

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"

	"github.com/grafana/mimir/pkg/streamingpromql/optimize"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sharding"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/util/promqlext"
)

const (
	metricName = "__name__"

	// LegLabel tags each leg when a partitioned query is lowered to public PromQL.
	LegLabel = "zz_partition_leg"
)

// Snapshot simulates the label metadata the query-frontend could fetch before planning.
type Snapshot struct{ Series []storage.Series }

func (s Snapshot) matching(matchers []*labels.Matcher) []labels.Labels {
	var out []labels.Labels
	for _, series := range s.Series {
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

func (s Snapshot) labelNames(matchers []*labels.Matcher) []string {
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

func (s Snapshot) valueCounts(name string, matchers []*labels.Matcher, into map[string]int) {
	for _, l := range s.matching(matchers) {
		if v := l.Get(name); v != "" {
			into[v]++
		}
	}
}

// analysis describes whether a subtree can be evaluated per leg when partitioned on L.
type analysis struct {
	ok         bool
	why        string   // Why not, if !ok.
	constant   bool     // No selectors below this node.
	reduces    bool     // Contains an aggregation that keeps L, or a vector/vector join.
	replicated []string // Subtrees evaluated in full in every leg.
}

func fail(format string, args ...any) analysis {
	return analysis{why: fmt.Sprintf(format, args...)}
}

func merge(as ...analysis) analysis {
	res := analysis{ok: true, constant: true}
	for _, a := range as {
		res.ok = res.ok && a.ok
		res.constant = res.constant && a.constant
		res.reduces = res.reduces || a.reduces
		res.replicated = append(res.replicated, a.replicated...)
	}
	return res
}

func isConstant(e parser.Expr) bool {
	constant := true
	parser.Inspect(e, func(n parser.Node, _ []parser.Node) error {
		if _, ok := n.(*parser.VectorSelector); ok {
			constant = false
		}
		return nil
	})
	return constant
}

func analyze(e parser.Expr, L string) analysis {
	switch n := e.(type) {
	case *parser.NumberLiteral, *parser.StringLiteral:
		return analysis{ok: true, constant: true}
	case *parser.ParenExpr:
		return analyze(n.Expr, L)
	case *parser.UnaryExpr:
		return analyze(n.Expr, L)
	case *parser.StepInvariantExpr:
		return analyze(n.Expr, L)
	case *parser.SubqueryExpr:
		return analyze(n.Expr, L)
	case *parser.MatrixSelector:
		return analyze(n.VectorSelector, L)
	case *parser.VectorSelector:
		if L == metricName {
			return fail("cannot partition on %s", metricName)
		}
		return analysis{ok: true}
	case *parser.Call:
		return analyzeCall(n, L)
	case *parser.AggregateExpr:
		return analyzeAggregation(n, L)
	case *parser.BinaryExpr:
		a, _, _ := analyzeBinary(n, L)
		return a
	}
	return fail("unsupported expression %T", e)
}

func analyzeCall(n *parser.Call, L string) analysis {
	switch n.Func.Name {
	case "label_replace", "label_join":
		if dst, ok := n.Args[1].(*parser.StringLiteral); ok && dst.Val == L {
			return fail("%s writes %s", n.Func.Name, L)
		}
	case "histogram_quantile", "histogram_fraction":
		if L == "le" {
			return fail("%s consumes le", n.Func.Name)
		}
	case "absent", "absent_over_time", "scalar", "vector", "time", "info", "sort", "sort_desc", "sort_by_label", "sort_by_label_desc":
		return fail("function %s is not supported by the prototype", n.Func.Name)
	}
	parts := []analysis{{ok: true, constant: true}}
	for _, arg := range n.Args {
		if t := arg.Type(); t == parser.ValueTypeScalar || t == parser.ValueTypeString {
			if !isConstant(arg) {
				return fail("non-constant scalar argument to %s", n.Func.Name)
			}
			continue
		}
		a := analyze(arg, L)
		if !a.ok {
			return a
		}
		parts = append(parts, a)
	}
	return merge(parts...)
}

func keeps(n *parser.AggregateExpr, L string) bool {
	if n.Without {
		return !slices.Contains(n.Grouping, L)
	}
	return slices.Contains(n.Grouping, L)
}

// AggName renders an aggregation's operator and grouping, for reports.
func AggName(n *parser.AggregateExpr) string {
	switch {
	case n.Without:
		return fmt.Sprintf("%s without (%s)", n.Op, strings.Join(n.Grouping, ", "))
	case len(n.Grouping) > 0:
		return fmt.Sprintf("%s by (%s)", n.Op, strings.Join(n.Grouping, ", "))
	}
	return n.Op.String()
}

func analyzeAggregation(n *parser.AggregateExpr, L string) analysis {
	if n.Param != nil && !isConstant(n.Param) {
		return fail("non-constant parameter to %s", n.Op)
	}
	if s, ok := n.Param.(*parser.StringLiteral); ok && n.Op == parser.COUNT_VALUES && s.Val == L {
		return fail("count_values writes %s", L)
	}
	inner := analyze(n.Expr, L)
	if !inner.ok {
		return inner
	}
	if !keeps(n, L) {
		return fail("%s drops %s", AggName(n), L)
	}
	inner.reduces = true
	return inner
}

// analyzeBinary analyses a binary operation and returns which sides get the partition matcher.
func analyzeBinary(n *parser.BinaryExpr, L string) (analysis, bool, bool) {
	lhs, rhs := analyze(n.LHS, L), analyze(n.RHS, L)
	lConst, rConst := isConstant(n.LHS), isConstant(n.RHS)
	switch {
	case lConst && rConst:
		return analysis{ok: true, constant: true}, true, true
	case lConst:
		return rhs, true, true
	case rConst:
		return lhs, true, true
	}
	if n.LHS.Type() == parser.ValueTypeScalar || n.RHS.Type() == parser.ValueTypeScalar {
		return fail("non-constant scalar operand"), false, false
	}

	vm := n.VectorMatching
	matchKeeps := vm.On == slices.Contains(vm.MatchingLabels, L) // on(..L..), or ignoring(...) without L.
	if slices.Contains(vm.Include, L) {
		return fail("group modifier copies %s from the other side", L), false, false
	}
	both := lhs.ok && rhs.ok && matchKeeps
	join := analysis{ok: true, constant: true, reduces: true}
	replicate := func(a analysis, other parser.Expr) analysis {
		a = merge(join, a)
		a.replicated = append(a.replicated, other.String())
		return a
	}

	switch {
	case n.Op == parser.LOR:
		if !both {
			return fail("or needs both sides partitioned on %s", L), false, false
		}
		return merge(join, lhs, rhs), true, true
	case n.Op == parser.LAND || n.Op == parser.LUNLESS || vm.Card == parser.CardManyToOne:
		if !lhs.ok {
			return lhs, false, false
		}
		if both {
			return merge(join, lhs, rhs), true, true
		}
		return replicate(lhs, n.RHS), true, false
	case vm.Card == parser.CardOneToMany:
		if !rhs.ok {
			return rhs, false, false
		}
		if both {
			return merge(join, lhs, rhs), true, true
		}
		return replicate(rhs, n.LHS), false, true
	}
	// One-to-one.
	if !matchKeeps {
		return fail("one-to-one matching drops %s from the result", L), false, false
	}
	switch {
	case both:
		return merge(join, lhs, rhs), true, true
	case lhs.ok:
		return replicate(lhs, n.RHS), true, false
	case rhs.ok:
		return replicate(rhs, n.LHS), false, true
	}
	return lhs, false, false
}

// apply adds m to every partitioned selector below e, and calls visit for each of them.
func apply(e parser.Expr, L string, m *labels.Matcher, visit func(*parser.VectorSelector)) {
	switch n := e.(type) {
	case *parser.VectorSelector:
		if m != nil {
			n.LabelMatchers = append(n.LabelMatchers, m)
		}
		if visit != nil {
			visit(n)
		}
	case *parser.MatrixSelector:
		apply(n.VectorSelector, L, m, visit)
	case *parser.BinaryExpr:
		_, l, r := analyzeBinary(n, L)
		if l {
			apply(n.LHS, L, m, visit)
		}
		if r {
			apply(n.RHS, L, m, visit)
		}
	default:
		for _, c := range children(e) {
			apply(*c, L, m, visit)
		}
	}
}

func children(e parser.Expr) []*parser.Expr {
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

func decomposable(n *parser.AggregateExpr) bool {
	switch n.Op {
	case parser.SUM, parser.COUNT, parser.MIN, parser.MAX, parser.GROUP, parser.TOPK, parser.BOTTOMK:
		return n.Param == nil || isConstant(n.Param)
	}
	return false
}

func reaggregate(op parser.ItemType) parser.ItemType {
	if op == parser.COUNT {
		return parser.SUM
	}
	return op
}

// target is a maximal subtree evaluated per leg.
type target struct {
	expr     parser.Expr           // Subtree evaluated per leg.
	pushed   *parser.AggregateExpr // Decomposable parent pushed into every leg, or nil.
	depth    int
	analysis analysis
}

// walk finds the maximal partitionable subtrees top-down and replaces each with onTarget's result.
func walk(e parser.Expr, L string, depth int, onTarget func(target) parser.Expr) parser.Expr {
	if e.Type() == parser.ValueTypeVector {
		if a := analyze(e, L); a.ok && a.reduces {
			return onTarget(target{expr: e, depth: depth, analysis: a})
		}
		if agg, ok := e.(*parser.AggregateExpr); ok && decomposable(agg) {
			if a := analyze(agg.Expr, L); a.ok && a.reduces {
				return onTarget(target{expr: agg.Expr, pushed: agg, depth: depth, analysis: a})
			}
		}
	}
	for _, c := range children(e) {
		*c = walk(*c, L, depth+1, onTarget)
	}
	return e
}

func targets(e parser.Expr, L string) []target {
	var out []target
	walk(e, L, 0, func(tg target) parser.Expr {
		out = append(out, tg)
		if tg.pushed != nil {
			return tg.pushed
		}
		return tg.expr
	})
	return out
}

type choice struct {
	label   string
	counts  map[string]int
	targets []target
}

// Pass is the generalised group-partitioning prototype AST pass.
type Pass struct {
	snapshot   Snapshot
	partitions int
	report     func(format string, args ...any)
}

// NewPass returns a pass that splits queries into partitions legs plus a catch-all leg. report may be nil.
func NewPass(snapshot Snapshot, partitions int, report func(format string, args ...any)) *Pass {
	return &Pass{snapshot: snapshot, partitions: partitions, report: report}
}

func (p *Pass) Name() string { return "Group partitioning (generalised prototype)" }

func (p *Pass) log(format string, args ...any) {
	if p.report != nil {
		p.report(format, args...)
	}
}

// Applicable reports whether some label can partition expr.
func (p *Pass) Applicable(expr parser.Expr) bool {
	_, ok := (&Pass{snapshot: p.snapshot, partitions: p.partitions}).choose(expr)
	return ok
}

func (p *Pass) choose(expr parser.Expr) (choice, bool) {
	var selectors []*parser.VectorSelector
	parser.Inspect(expr, func(n parser.Node, _ []parser.Node) error {
		if vs, ok := n.(*parser.VectorSelector); ok {
			selectors = append(selectors, vs)
		}
		return nil
	})
	set := map[string]struct{}{}
	for _, vs := range selectors {
		for _, n := range p.snapshot.labelNames(vs.LabelMatchers) {
			if n != metricName {
				set[n] = struct{}{}
			}
		}
	}
	var candidates []string
	for n := range set {
		candidates = append(candidates, n)
	}
	sort.Strings(candidates)

	var best choice
	bestDepth := -1
	for _, L := range candidates {
		tgs := targets(expr, L)
		counts := map[string]int{}
		if len(tgs) == 0 {
			for _, vs := range selectors {
				p.snapshot.valueCounts(L, vs.LabelMatchers, counts)
			}
			why := analyze(expr, L).why
			if why == "" {
				why = "no aggregation or join that keeps it"
			}
			p.log("candidate %-26q values=%-4d rejected: %s", L, len(counts), why)
			continue
		}
		for _, tg := range tgs {
			apply(tg.expr, L, nil, func(vs *parser.VectorSelector) { p.snapshot.valueCounts(L, vs.LabelMatchers, counts) })
		}
		if len(counts) < p.partitions {
			p.log("candidate %-26q values=%-4d rejected: fewer values than the %d partitions", L, len(counts), p.partitions)
			continue
		}
		depth := tgs[0].depth
		for _, tg := range tgs {
			depth = min(depth, tg.depth)
		}
		p.log("candidate %-26q values=%-4d usable: %d subtree(s), shallowest at depth %d", L, len(counts), len(tgs), depth)
		if bestDepth == -1 || depth < bestDepth || (depth == bestDepth && len(counts) > len(best.counts)) {
			best, bestDepth = choice{label: L, counts: counts, targets: tgs}, depth
		}
	}
	return best, bestDepth != -1
}

func (p *Pass) Apply(_ context.Context, expr parser.Expr, _ *planning.QueryParameters) (parser.Expr, error) {
	ch, ok := p.choose(expr)
	if !ok {
		return expr, nil
	}
	buckets, all, loads := Partition(ch.counts, p.partitions)
	p.log("chosen partition label %q: bucket series loads=%v, catch-all regexp=%d bytes", ch.label, loads, len(all))

	var err error
	rewritten := walk(expr, ch.label, 0, func(tg target) parser.Expr {
		base := tg.expr
		if tg.pushed != nil {
			base = tg.pushed
			p.log("pushed into every leg and re-aggregated on the frontend: %s -> %s", AggName(tg.pushed), reaggregate(tg.pushed.Op))
		}
		for _, r := range tg.analysis.replicated {
			p.log("replicated in every leg (evaluated %d times): %s", p.partitions+1, r)
		}
		mk := func(t labels.MatchType, v string) parser.Expr {
			leg, e := promqlext.NewPromQLParser().ParseExpr(base.String())
			if e != nil {
				err = e
				return base
			}
			m, e := labels.NewMatcher(t, ch.label, v)
			if e != nil {
				err = e
				return base
			}
			inner := leg
			if tg.pushed != nil {
				inner = leg.(*parser.AggregateExpr).Expr
			}
			apply(inner, ch.label, m, nil)
			return leg
		}
		var legs parser.Expressions
		for _, b := range buckets {
			legs = append(legs, mk(labels.MatchRegexp, b))
		}
		legs = append(legs, mk(labels.MatchNotRegexp, all))
		concat := &parser.Call{Func: sharding.ConcatFunction, Args: legs}
		if tg.pushed == nil {
			return concat
		}
		return &parser.AggregateExpr{Op: reaggregate(tg.pushed.Op), Param: tg.pushed.Param, Grouping: tg.pushed.Grouping, Without: tg.pushed.Without, Expr: concat}
	})
	return rewritten, err
}

type prefixGroup struct {
	pattern string // Regexp fragment: QuoteMeta(prefix)+".*" or QuoteMeta(exact value).
	load    int
}

// prefixGroups splits the values sharing prefix into prefix-free groups whose load is at most target.
func prefixGroups(values []string, counts map[string]int, prefix string, target int) []prefixGroup {
	load := 0
	for _, v := range values {
		load += counts[v]
	}
	if load <= target {
		return []prefixGroup{{pattern: regexp.QuoteMeta(prefix) + ".*", load: load}}
	}
	var out []prefixGroup
	childValues := map[string][]string{}
	var childKeys []string
	for _, v := range values {
		if len(v) == len(prefix) {
			out = append(out, prefixGroup{pattern: regexp.QuoteMeta(v), load: counts[v]})
			continue
		}
		key := v[:len(prefix)+1]
		if _, ok := childValues[key]; !ok {
			childKeys = append(childKeys, key)
		}
		childValues[key] = append(childValues[key], v)
	}
	for _, key := range childKeys {
		out = append(out, prefixGroups(childValues[key], counts, key, target)...)
	}
	return out
}

// Partition returns one regexp per bucket, the catch-all (negated) regexp and the bucket series loads.
// Prefix groups are assigned to buckets longest-processing-time-first to balance series counts.
func Partition(counts map[string]int, k int) (buckets []string, all string, loads []int) {
	total := 0
	values := make([]string, 0, len(counts))
	for v, c := range counts {
		total += c
		values = append(values, v)
	}
	sort.Strings(values)
	items := prefixGroups(values, counts, "", max(1, total/(4*k)))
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

// Concat is one __sharded_concat__ that is not nested inside another one.
type Concat struct {
	Legs           []parser.Expr
	InsideSubquery bool
}

// OutermostConcats returns every __sharded_concat__ in expr that is not nested inside another one.
func OutermostConcats(expr parser.Expr) []Concat {
	var out []Concat
	parser.Inspect(expr, func(n parser.Node, path []parser.Node) error {
		c, ok := n.(*parser.Call)
		if !ok || c.Func.Name != sharding.ConcatFunction.Name {
			return nil
		}
		inSubquery := false
		for _, p := range path {
			if pc, ok := p.(*parser.Call); ok && pc.Func.Name == sharding.ConcatFunction.Name {
				return nil
			}
			if _, ok := p.(*parser.SubqueryExpr); ok {
				inSubquery = true
			}
		}
		out = append(out, Concat{Legs: c.Args, InsideSubquery: inSubquery})
		return nil
	})
	return out
}

// Lower rewrites every __sharded_concat__ in expr, in place, into public PromQL that any engine and
// the query-frontend accept:
//
//	label_replace((label_replace(leg0, "zz_partition_leg", "0", "", "") or ... or label_replace(legN, ...)), "zz_partition_leg", "", "", "")
//
// The tag keeps the legs' label sets distinct, so "or" never drops a series. Removing the tag at the end
// gives the legs' own label sets back. If two legs return the same series, removing the tag fails the
// query with a duplicate label set error, so overlapping legs are reported rather than hidden.
//
// A concat directly below an aggregation is the re-aggregation of a parent pushed into every leg, where
// legs are expected to return the same label sets (for example one {} series per leg for a pushed
// count). There the tag is left for the aggregation to remove: by (...) drops it, without (...) gets it
// added to its list, and topk/bottomk, which keep their input labels, have it removed afterwards.
func Lower(expr parser.Expr) parser.Expr {
	if agg, ok := expr.(*parser.AggregateExpr); ok {
		if c, ok := agg.Expr.(*parser.Call); ok && c.Func.Name == sharding.ConcatFunction.Name {
			agg.Expr = taggedUnion(c)
			if agg.Without {
				agg.Grouping = append(agg.Grouping, LegLabel)
			}
			if agg.Op == parser.TOPK || agg.Op == parser.BOTTOMK {
				return labelReplace(agg, LegLabel, "")
			}
			return agg
		}
	}
	if c, ok := expr.(*parser.Call); ok && c.Func.Name == sharding.ConcatFunction.Name {
		return labelReplace(taggedUnion(c), LegLabel, "")
	}
	for _, c := range children(expr) {
		*c = Lower(*c)
	}
	return expr
}

func taggedUnion(concat *parser.Call) parser.Expr {
	var union parser.Expr
	for i, leg := range concat.Args {
		tagged := labelReplace(Lower(leg), LegLabel, strconv.Itoa(i))
		if union == nil {
			union = tagged
			continue
		}
		union = &parser.BinaryExpr{Op: parser.LOR, LHS: union, RHS: tagged, VectorMatching: &parser.VectorMatching{Card: parser.CardManyToMany}}
	}
	return &parser.ParenExpr{Expr: union}
}

// NormalizeAnnotations removes the expression position from each annotation and deduplicates them, so
// that the annotations of a query and of its rewritten form can be compared.
func NormalizeAnnotations(annotations []string) []string {
	annotationPosition := regexp.MustCompile(` \(\d+:\d+\)$`)
	set := map[string]struct{}{}
	for _, a := range annotations {
		set[annotationPosition.ReplaceAllString(a, "")] = struct{}{}
	}
	out := make([]string, 0, len(set))
	for a := range set {
		out = append(out, a)
	}
	sort.Strings(out)
	return out
}

func labelReplace(e parser.Expr, dst, value string) parser.Expr {
	str := func(s string) parser.Expr { return &parser.StringLiteral{Val: s} }
	return &parser.Call{Func: parser.Functions["label_replace"], Args: parser.Expressions{e, str(dst), str(value), str(""), str("")}}
}

type staticShardingLimits struct{ shards int }

func (l staticShardingLimits) QueryShardingTotalShards(string) int        { return l.shards }
func (l staticShardingLimits) QueryShardingMaxRegexpSizeBytes(string) int { return 0 }
func (l staticShardingLimits) QueryShardingMaxShardedQueries(string) int  { return 0 }

// HashShardingPass returns today's MQE query-sharding AST pass with a fixed number of shards.
func HashShardingPass(shards int) optimize.ASTOptimizationPass {
	return sharding.NewOptimizationPass(staticShardingLimits{shards: shards}, 0, nil, prometheus.NewRegistry(), log.NewNopLogger())
}
