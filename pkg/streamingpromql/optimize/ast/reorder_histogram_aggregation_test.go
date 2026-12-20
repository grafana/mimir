// SPDX-License-Identifier: AGPL-3.0-only

package ast_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/streamingpromql/optimize/ast"
	"github.com/grafana/mimir/pkg/util/promqlext"
)

var testCasesReorderHistogramAggregation = map[string]string{
	`histogram_sum(sum(foo))`:                         `sum(histogram_sum(foo))`,
	`sum(histogram_sum(foo))`:                         `sum(histogram_sum(foo))`,
	`histogram_sum(avg(foo))`:                         `avg(histogram_sum(foo))`,
	`avg(histogram_sum(foo))`:                         `avg(histogram_sum(foo))`,
	`histogram_sum(sum(rate(foo[2m])))`:               `sum(histogram_sum(rate(foo[2m])))`,
	`sum(histogram_sum(rate(foo[2m])))`:               `sum(histogram_sum(rate(foo[2m])))`,
	`histogram_sum(avg(rate(foo[2m])))`:               `avg(histogram_sum(rate(foo[2m])))`,
	`avg(histogram_sum(rate(foo[2m])))`:               `avg(histogram_sum(rate(foo[2m])))`,
	`histogram_count(sum(foo))`:                       `sum(histogram_count(foo))`,
	`sum(histogram_count(foo))`:                       `sum(histogram_count(foo))`,
	`histogram_count(avg(foo))`:                       `avg(histogram_count(foo))`,
	`avg(histogram_count(foo))`:                       `avg(histogram_count(foo))`,
	`histogram_count(sum(rate(foo[2m])))`:             `sum(histogram_count(rate(foo[2m])))`,
	`sum(histogram_count(rate(foo[2m])))`:             `sum(histogram_count(rate(foo[2m])))`,
	`histogram_count(avg(rate(foo[2m])))`:             `avg(histogram_count(rate(foo[2m])))`,
	`avg(histogram_count(rate(foo[2m])))`:             `avg(histogram_count(rate(foo[2m])))`,
	`(((histogram_sum(sum(foo)))))`:                   `(((sum(histogram_sum(foo)))))`,
	`histogram_count((((avg(((rate((foo[2m])))))))))`: `avg(histogram_count(rate(foo[2m])))`,
	`histogram_sum(sum(foo+bar))`:                     `sum(histogram_sum(foo+bar))`,
	`histogram_sum(sum(foo)+sum(bar))`:                `histogram_sum(sum(foo)+sum(bar))`,
	"histogram_sum(sum by (job) (foo))":               "sum by (job) (histogram_sum(foo))",
	"histogram_sum(sum without (job) (foo))":          "sum without (job) (histogram_sum(foo))",
	"histogram_sum(rate(foo[2m]))":                    "histogram_sum(rate(foo[2m]))",
	`3 + (((histogram_sum(sum(foo)))))`:               `3 + (((sum(histogram_sum(foo)))))`,
	`vector(3) + (((histogram_sum(sum(foo)))))`:       `vector(3) + (((sum(histogram_sum(foo)))))`,
	`histogram_sum(sum(foo @ 1234 * bar))`:            `sum(histogram_sum(foo @ 1234 * bar))`,
	// Sorting functions don't change labels, so the histogram function can move below the aggregation and above them.
	`histogram_sum(sum(sort(foo)))`:                              `sum(histogram_sum(sort(foo)))`,
	`histogram_count(avg(sort_desc(foo)))`:                       `avg(histogram_count(sort_desc(foo)))`,
	`histogram_sum(sum(sort_by_label(foo, "job")))`:              `sum(histogram_sum(sort_by_label(foo, "job")))`,
	`histogram_count(avg(sort_by_label_desc(foo + bar, "job")))`: `avg(histogram_count(sort_by_label_desc(foo + bar, "job")))`,

	// Unsupported aggregations
	`histogram_sum(max(foo))`:     `histogram_sum(max(foo))`,
	`max(histogram_sum(foo))`:     `max(histogram_sum(foo))`,
	`histogram_count(max(foo))`:   `histogram_count(max(foo))`,
	`max(histogram_count(foo))`:   `max(histogram_count(foo))`,
	`histogram_sum(count(foo))`:   `histogram_sum(count(foo))`,
	`count(histogram_sum(foo))`:   `count(histogram_sum(foo))`,
	`histogram_count(group(foo))`: `histogram_count(group(foo))`,
	`group(histogram_count(foo))`: `group(histogram_count(foo))`,

	// Do not reorder when __name__ is used in grouping or matcher as the histogram function drops the metric name which will cause incorrect aggregations or vector cannot contain metrics with the same labelset error.
	`histogram_sum(sum by (__name__) (foo))`:                        `histogram_sum(sum by (__name__) (foo))`,
	`histogram_sum(sum({__name__=~"foo.*"}))`:                       `histogram_sum(sum({__name__=~"foo.*"}))`,
	`histogram_sum(sum(rate({__name__=~"foo.*"}[2m])))`:             `histogram_sum(sum(rate({__name__=~"foo.*"}[2m])))`,
	`histogram_sum(sum(sort_by_label({__name__=~"foo.*"}, "job")))`: `histogram_sum(sum(sort_by_label({__name__=~"foo.*"}, "job")))`,
	`histogram_sum(sum(sort({__name__=~"foo.*"})))`:                 `histogram_sum(sum(sort({__name__=~"foo.*"})))`,

	// __type__ and __unit__ are dropped together with __name__, so the same rules apply to them.
	`histogram_sum(sum by (__type__) (foo))`:                       `histogram_sum(sum by (__type__) (foo))`,
	`histogram_sum(sum by (job, __unit__) (foo))`:                  `histogram_sum(sum by (job, __unit__) (foo))`,
	`histogram_sum(sum({__type__=~"gauge.*"}))`:                    `histogram_sum(sum({__type__=~"gauge.*"}))`,
	`histogram_count(avg(rate({__unit__!="bytes", job="a"}[2m])))`: `histogram_count(avg(rate({__unit__!="bytes", job="a"}[2m])))`,
	`histogram_sum(sum(sort_by_label({__unit__=~".+"}, "job")))`:   `histogram_sum(sum(sort_by_label({__unit__=~".+"}, "job")))`,
	// Known limitation: series with the same name that differ only in __type__ or __unit__ collide after the reorder, because the mapper can't see the data.
	// This is accepted, because the rewrite is experimental and disabled by default.
	`histogram_sum(sum(foo{__type__="histogram"}))`: `sum(histogram_sum(foo{__type__="histogram"}))`,
	// Exact matchers on them are fine.
	`histogram_sum(sum(foo{__type__="histogram", __unit__="seconds"}))`: `sum(histogram_sum(foo{__type__="histogram", __unit__="seconds"}))`,
}

func TestReorderHistogramAggregation(t *testing.T) {
	ctx := context.Background()

	for input, expected := range testCasesReorderHistogramAggregation {
		t.Run(input, func(t *testing.T) {
			expectedExpr, err := promqlext.NewPromQLParser().ParseExpr(expected)
			require.NoError(t, err)

			inputExpr, err := promqlext.NewPromQLParser().ParseExpr(input)
			require.NoError(t, err)
			inputExpr, err = preprocessQuery(t, inputExpr)
			require.NoError(t, err)

			optimizer := ast.NewReorderHistogramAggregationMapper()
			outputExpr, err := optimizer.Map(ctx, inputExpr)
			require.NoError(t, err)

			require.Equal(t, expectedExpr.String(), outputExpr.String())
			require.Equal(t, input != expected, optimizer.HasChanged())
		})
	}
}

func TestReorderHistogramAggregationWithData(t *testing.T) {
	testASTOptimizationPassWithData(t, `
		load 1m
			foo	{{schema:0 sum:4 count:4 buckets:[1 2 1]}}+{{sum:2 count:1 buckets:[1] offset:1}}x<num samples>
			bar	{{schema:0 sum:4 count:4 buckets:[1 2 1]}}+{{sum:4 count:2 buckets:[1 2] offset:1}}x<num samples>
	`, testCasesReorderHistogramAggregation)
}
