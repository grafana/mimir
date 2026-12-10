// SPDX-License-Identifier: AGPL-3.0-only

package grouppartition

import (
	"testing"

	"github.com/grafana/dskit/user"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/frontend/querymiddleware/testdatagen"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sharding"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/testutils"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
)

// TestLower checks that the public-PromQL form of every partitioned query returns the original result.
func TestLower(t *testing.T) {
	from, to := inspectionWindow()
	ctx := user.InjectOrgID(t.Context(), "tenant-1")
	eng, err := NewEngine()
	require.NoError(t, err)

	for _, c := range Cases(from, to) {
		t.Run(c.ID, func(t *testing.T) {
			queryable := testdatagen.StorageSeriesQueryable(c.All())
			pass := NewPass(Snapshot{Series: c.Known}, partitions, nil)
			if !pass.Applicable(parse(t, c.Query)) {
				t.Skip("not applicable")
			}
			params := &planning.QueryParameters{TimeRange: types.NewInstantQueryTimeRange(to), LookbackDelta: streamingpromql.DefaultLookbackDelta, OriginalExpression: c.Query}
			rewritten, err := pass.Apply(ctx, parse(t, c.Query), params)
			require.NoError(t, err)
			lowered := Lower(rewritten).String()
			require.NotContains(t, lowered, "__sharded_concat__")

			expected := instant(t, ctx, eng, queryable, c.Query, to)
			actual := instant(t, ctx, eng, queryable, lowered, to)
			// Annotation positions differ between the two expressions, so compare them separately without positions.
			testutils.RequireEqualResults(t, lowered, expected, actual, true)
			expectedWarnings, expectedInfos := expected.Warnings.AsStrings("", 0, 0)
			actualWarnings, actualInfos := actual.Warnings.AsStrings("", 0, 0)
			require.Equal(t, NormalizeAnnotations(expectedWarnings), NormalizeAnnotations(actualWarnings))
			require.Equal(t, NormalizeAnnotations(expectedInfos), NormalizeAnnotations(actualInfos))
		})
	}
}

// TestLower_OverlappingLegsFail checks that legs returning the same series make the lowered query fail
// instead of being deduplicated by "or".
func TestLower_OverlappingLegsFail(t *testing.T) {
	from, to := inspectionWindow()
	c, ok := CaseByID("2a", from, to)
	require.True(t, ok)
	ctx := user.InjectOrgID(t.Context(), "tenant-1")
	eng, err := NewEngine()
	require.NoError(t, err)

	// Two legs that both return every span_name group.
	leg := `sum by (span_name) (rate(otel_spanmetrics_calls_total[4m]))`
	lowered := Lower(&parser.Call{Func: sharding.ConcatFunction, Args: parser.Expressions{parse(t, leg), parse(t, leg)}})

	_, _, err = Instant(ctx, eng, testdatagen.StorageSeriesQueryable(c.All()), lowered.String(), to)
	require.ErrorContains(t, err, "same labelset")
}
