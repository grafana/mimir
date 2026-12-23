// SPDX-License-Identifier: AGPL-3.0-only

package streamingpromql

import (
	"bufio"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/grafana/regexp"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/querier/stats"
)

func TestCanonicalExpression(t *testing.T) {
	p := newCanonicalExpressionTestPlanner(t)
	start := timestamp.Time(1234567)
	end := start.Add(time.Hour)
	step := time.Minute

	for _, tt := range []struct {
		expr string
		want string
	}{
		{"foo offset range()", "foo offset 1h"},
		{"foo offset -range()", "foo offset -1h"},
		{"foo offset (range() - 1h)", "foo"},
		{"foo @ start()", "foo @ 1234.567"},
		{"foo @ end()", "foo @ 4834.567"},
		{"rate(foo[range()] smoothed)", "rate(foo[1h] smoothed)"},
		{"rate(foo[step()] anchored @ end())", "rate(foo[1m] anchored @ 4834.567)"},
		{"max_over_time((foo + bar)[range():step()] @ end() offset -step())", "max_over_time((foo + bar)[1h:1m] @ 4834.567 offset -1m)"},
		{"max_over_time(foo[5m:])", "max_over_time(foo[5m:1m])"},
		{"foo + # comment\n bar", "foo + bar"},
		{`foo{b="two",a="one"}`, `foo{a="one",b="two"}`},
		{"foo > bool on (job) group_left (instance) bar", "foo > bool on (job) group_left (instance) bar"},
		{"foo + fill_left (2) fill_right (3) bar", "foo + fill_left (2) fill_right (3) bar"},
		{"info(foo, {job=~\".*\"})", "info(foo, {job=~\".*\"})"},
		{"1s1ms + step()", "1.001 + 60"},
	} {
		t.Run(tt.expr, func(t *testing.T) {
			expr := preprocessCanonicalExpressionTest(t, p, tt.expr, start, end, step)
			before := expr.String()
			got, err := canonicalExpression(expr)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
			require.Equal(t, before, expr.String(), "canonicalization must not modify the input")
		})
	}
}

func TestCanonicalExpressionEvaluation(t *testing.T) {
	p := newCanonicalExpressionTestPlanner(t)
	storage := promqltest.LoadedStorage(t, `
		load 1m
			foo 1+1x30
	`)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })
	engine, err := NewEngine(NewTestEngineOpts(), stats.NewQueryMetrics(nil), p)
	require.NoError(t, err)
	start := timestamp.Time(15 * time.Minute.Milliseconds())
	step := time.Minute

	for _, width := range []time.Duration{5 * time.Minute, 10 * time.Minute} {
		end := start.Add(width)
		original := "foo offset range() + foo @ end()"
		text, err := canonicalExpression(preprocessCanonicalExpressionTest(t, p, original, start, end, step))
		require.NoError(t, err)

		eval := func(text string) *promql.Result {
			q, err := engine.NewRangeQuery(t.Context(), storage, nil, text, start, end, step)
			require.NoError(t, err)
			t.Cleanup(q.Close)
			result := q.Exec(t.Context())
			require.NoError(t, result.Err)
			require.NotEmpty(t, result.Value)
			return result
		}
		require.Equal(t, eval(original), eval(text))
	}
}

func TestCanonicalExpressionAcrossTimeRanges(t *testing.T) {
	p := newCanonicalExpressionTestPlanner(t)
	start := timestamp.Time(0)
	for _, expr := range []string{
		"foo offset range()",
		"foo @ end()",
		"max_over_time(foo[range():1m])",
		"foo + range()",
		"foo + end()",
	} {
		t.Run(expr, func(t *testing.T) {
			short, err := canonicalExpression(preprocessCanonicalExpressionTest(t, p, expr, start, start.Add(time.Hour), time.Minute))
			require.NoError(t, err)
			long, err := canonicalExpression(preprocessCanonicalExpressionTest(t, p, expr, start, start.Add(2*time.Hour), time.Minute))
			require.NoError(t, err)
			require.NotEqual(t, short, long)
		})
	}
}

func TestCanonicalExpressionRejectsUnsafePrinting(t *testing.T) {
	p := newCanonicalExpressionTestPlanner(t)
	start := timestamp.Time(0)
	end := start.Add(time.Hour)

	// PreprocessExpr does not traverse aggregation parameters for @ modifiers.
	expr := preprocessCanonicalExpressionTest(t, p, "topk(scalar(foo @ start()), bar)", start, end, time.Minute)
	_, err := canonicalExpression(expr)
	require.ErrorContains(t, err, "unresolved @ modifier")

	// Different millisecond timestamps can print the same at extreme magnitudes.
	ts := int64(1<<56 + 1)
	_, err = canonicalExpression(&parser.VectorSelector{Timestamp: &ts})
	require.ErrorContains(t, err, "cannot be printed without losing precision")

	_, err = canonicalExpression(&parser.DurationExpr{})
	require.ErrorContains(t, err, "cannot print PromQL expression type")

	positiveZero, negativeZero := 0.0, math.Copysign(0, -1)
	binary := &parser.BinaryExpr{VectorMatching: &parser.VectorMatching{}}
	binary.VectorMatching.FillValues.LHS, binary.VectorMatching.FillValues.RHS = &positiveZero, &negativeZero
	_, err = canonicalExpression(binary)
	require.ErrorContains(t, err, "different signed zero fill values")
}

func TestCanonicalExpressionCorpus(t *testing.T) {
	p := newCanonicalExpressionTestPlanner(t)
	// Match the eval commands in promqltest. The query is the last capture.
	eval := regexp.MustCompile(`^eval(?:_\w+)?\s+(?:instant\s+(?:at\s+\S+\s+)?|range\s+from\s+\S+\s+to\s+\S+\s+step\s+\S+\s+)(.+)$`)
	opts := cmp.Options{
		cmpopts.EquateEmpty(),
		cmpopts.IgnoreUnexported(parser.AggregateExpr{}, parser.BinaryExpr{}, parser.VectorSelector{}),
		cmpopts.IgnoreTypes(posrange.PositionRange{}),
		cmpopts.IgnoreFields(parser.MatrixSelector{}, "EndPos", "RangeExpr"),
		cmpopts.IgnoreFields(parser.SubqueryExpr{}, "EndPos", "RangeExpr", "StepExpr", "OriginalOffsetExpr", "StartOrEnd"),
		cmpopts.IgnoreFields(parser.VectorSelector{}, "Name", "OriginalOffsetExpr", "StartOrEnd"),
		cmpopts.IgnoreFields(parser.NumberLiteral{}, "Duration"),
		cmpopts.IgnoreFields(parser.UnaryExpr{}, "StartPos"),
		cmpopts.SortSlices(func(a, b *labels.Matcher) bool { return a.String() < b.String() }),
		cmp.Comparer(func(a, b *labels.Matcher) bool { return a.Name == b.Name && a.Type == b.Type && a.Value == b.Value }),
		cmp.Comparer(func(a, b float64) bool {
			return math.Float64bits(a) == math.Float64bits(b) || math.IsNaN(a) && math.IsNaN(b)
		}),
	}

	start := timestamp.Time(4_007)
	step := time.Minute
	checked := 0
	for _, dir := range []string{"upstream", "ours", "ours-only"} {
		files, err := filepath.Glob(filepath.Join("testdata", dir, "*.test"))
		require.NoError(t, err)
		require.NotEmpty(t, files)
		for _, file := range files {
			t.Run(file, func(t *testing.T) {
				input, err := os.ReadFile(file)
				require.NoError(t, err)
				scanner := bufio.NewScanner(strings.NewReader(string(input)))
				for line := 1; scanner.Scan(); line++ {
					match := eval.FindStringSubmatch(strings.TrimSpace(scanner.Text()))
					if match == nil {
						continue
					}
					query := match[1]
					previous := map[string]parser.Expr{}
					for _, width := range []time.Duration{time.Hour, 2 * time.Hour} {
						expr, err := p.parser.ParseExpr(query)
						if err != nil {
							continue // Includes intentionally invalid queries.
						}
						p.ensureSubqueryStepsPopulated(expr)
						end := start.Add(width)
						expr, err = promql.PreprocessExpr(expr, start, end, step)
						if err != nil {
							continue // Some queries only preprocess at their original step or range.
						}
						text, err := canonicalExpression(expr)
						if err != nil {
							continue // Unsupported expressions fall back rather than supply a key.
						}
						parsed := preprocessCanonicalExpressionTest(t, p, text, start, end, step)
						again, err := canonicalExpression(parsed)
						require.NoErrorf(t, err, "%s:%d: %s", file, line, query)
						require.Equalf(t, text, again, "%s:%d: %s", file, line, query)
						// Compare the AST fields used by planning, not just its printed form.
						require.Emptyf(t, cmp.Diff(expr, parsed, opts...), "%s:%d: %s -> %s", file, line, query, text)
						if earlier, ok := previous[text]; ok {
							require.Emptyf(t, cmp.Diff(earlier, expr, opts...), "%s:%d: %s shared text across ranges", file, line, query)
						}
						previous[text] = expr
						checked++
					}
				}
				require.NoError(t, scanner.Err())
			})
		}
	}
	require.Greater(t, checked, 1000, "expected broad corpus coverage")
	t.Logf("checked %d preprocessed expressions", checked)
}

func newCanonicalExpressionTestPlanner(t *testing.T) *QueryPlanner {
	t.Helper()
	p, err := NewQueryPlannerWithoutOptimizationPasses(NewTestEngineOpts(), NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	return p
}

func preprocessCanonicalExpressionTest(t *testing.T, p *QueryPlanner, query string, start, end time.Time, step time.Duration) parser.Expr {
	t.Helper()
	expr, err := p.parser.ParseExpr(query)
	require.NoErrorf(t, err, "parse %q", query)
	p.ensureSubqueryStepsPopulated(expr)
	expr, err = promql.PreprocessExpr(expr, start, end, step)
	require.NoErrorf(t, err, "preprocess %q", query)
	return expr
}
