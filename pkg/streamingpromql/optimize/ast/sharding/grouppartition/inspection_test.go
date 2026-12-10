// SPDX-License-Identifier: AGPL-3.0-only

// The case_*_test.go inspection tests print, for one synthetic query shape each, today's hash sharding
// and group partitioning side by side: the rewritten AST, the series each leg sends to the frontend,
// the plan with remote execution, and an end-to-end comparison with the unsharded engine. They are
// not production tests.
//
// Run with:
//
//	ZZ_FULL=1 go test ./pkg/streamingpromql/optimize/ast/sharding/grouppartition/ -run 'TestCase' -count=1 -v
package grouppartition

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"testing"
	"time"

	"github.com/grafana/dskit/user"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/frontend/querymiddleware/testdatagen"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/remoteexec"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/testutils"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/promqlext"
)

const partitions = 4

func inspectionWindow() (time.Time, time.Time) {
	from := time.Unix(0, 0)
	return from, from.Add(30 * time.Minute)
}

// truncate shortens long regexps for readability. Set ZZ_FULL=1 to print them in full.
func truncate(s string) string {
	if os.Getenv("ZZ_FULL") == "1" {
		return s
	}
	return regexp.MustCompile(`"([^"]{22})[^"]+"`).ReplaceAllString(s, `"$1…"`)
}

func parse(t *testing.T, s string) parser.Expr {
	e, err := promqlext.NewPromQLParser().ParseExpr(s)
	require.NoError(t, err)
	return e
}

func instant(t *testing.T, ctx context.Context, eng promql.QueryEngine, q storage.Queryable, expr string, ts time.Time) *promql.Result {
	query, res, err := Instant(ctx, eng, q, expr, ts)
	require.NoError(t, err, expr)
	t.Cleanup(query.Close)
	return res
}

func printConcats(t *testing.T, ctx context.Context, eng promql.QueryEngine, q storage.Queryable, concats []Concat, ts time.Time) {
	grand := 0
	for i, c := range concats {
		per, total, err := CountLegs(ctx, eng, q, c.Legs, ts)
		require.NoError(t, err)
		grand += total
		note := ""
		if c.InsideSubquery {
			note = " (inside a subquery: this is per subquery step)"
		}
		fmt.Printf("  concat %d: series sent to the frontend per leg=%v total=%d%s\n", i, per, total, note)
	}
	fmt.Printf("  total series sent to the frontend: %d\n", grand)
}

func inspect(t *testing.T, id string) {
	from, to := inspectionWindow()
	c, ok := CaseByID(id, from, to)
	require.True(t, ok, id)
	all := c.All()
	queryable := testdatagen.StorageSeriesQueryable(all)
	ctx := user.InjectOrgID(t.Context(), "tenant-1")
	unsharded, err := NewEngine()
	require.NoError(t, err)
	params := &planning.QueryParameters{TimeRange: types.NewInstantQueryTimeRange(to), LookbackDelta: streamingpromql.DefaultLookbackDelta, OriginalExpression: c.Query}

	fmt.Printf("\n\n################################ %s: %s ################################\n", c.ID, c.Title)
	fmt.Printf("query: %s\n", c.Query)
	expected := instant(t, ctx, unsharded, queryable, c.Query, to)
	fmt.Printf("data: %d synthetic series (%d created after the metadata snapshot)\n", len(all), len(c.Late))
	fmt.Printf("unsharded result: %s with %d series\n", expected.Value.Type(), SeriesCount(expected))

	hashExpr, err := HashShardingPass(partitions).Apply(ctx, parse(t, c.Query), params)
	require.NoError(t, err)
	if concats := OutermostConcats(hashExpr); len(concats) == 0 {
		fmt.Printf("\nTODAY (hash sharding, %d shards): not sharded; the query is evaluated as a whole and returns %d series\n", partitions, SeriesCount(expected))
	} else {
		fmt.Printf("\nTODAY (hash sharding, %d shards): AST after sharding:\n%s\n", partitions, truncate(parser.Prettify(hashExpr)))
		printConcats(t, ctx, unsharded, queryable, concats, to)
	}

	fmt.Printf("\nPARTITIONING:\n")
	snapshot := Snapshot{Series: c.Known}
	pass := NewPass(snapshot, partitions, func(f string, a ...any) { fmt.Printf("  "+f+"\n", a...) })
	rewritten, err := pass.Apply(ctx, parse(t, c.Query), params)
	require.NoError(t, err)
	if !pass.Applicable(parse(t, c.Query)) {
		fmt.Printf("  NOT APPLICABLE: no label can partition this query\n")
		return
	}
	fmt.Printf("\nAST after partitioning:\n%s\n\n", truncate(parser.Prettify(rewritten)))
	printConcats(t, ctx, unsharded, queryable, OutermostConcats(rewritten), to)

	eng, err := NewEngine(NewPass(snapshot, partitions, nil))
	require.NoError(t, err)
	actual := instant(t, ctx, eng, queryable, c.Query, to)
	testutils.RequireEqualResults(t, c.Query, expected, actual, false)
	fmt.Printf("\nend-to-end result (%d series) == unsharded: OK\n", SeriesCount(actual))

	planner, err := NewPlanner(NewPass(snapshot, partitions, nil))
	require.NoError(t, err)
	planner.RegisterQueryPlanOptimizationPass(remoteexec.NewOptimizationPass())
	plan, err := planner.NewQueryPlan(ctx, c.Query, types.NewInstantQueryTimeRange(to), streamingpromql.DefaultLookbackDelta, false, nil, streamingpromql.NoopPlanningObserver{})
	require.NoError(t, err)
	fmt.Printf("\nPlan with remote execution:\n%s\n", truncate(plan.String()))
}
