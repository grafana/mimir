// SPDX-License-Identifier: AGPL-3.0-only

package ast_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/ast"
	"github.com/grafana/mimir/pkg/util/promqlext"
)

// These test cases are to be used in both TestPropagateMatchers and TestPropagateMatchersWithData, so the metrics and labels should be the same as the ones in the data loaded in TestPropagateMatchersWithData.
var testCasesPropagateMatchersWithData = map[string]string{
	`up`:                                 `up`,
	`up{foo="bar"}`:                      `up{foo="bar"}`,
	`up * on(foo) group_left down`:       `up * on(foo) group_left down`,
	`up * ignoring(foo) group_left down`: `up * ignoring(foo) group_left down`,
	`up{foo="bar"} * 1`:                  `up{foo="bar"} * 1`,
	`up * down`:                          `up * down`,
	`up{foo="bar"} * down{foo="bar"}`:    `up{foo="bar"} * down{foo="bar"}`,
	`up{foo="bar"} * down`:               `up{foo="bar"} * down{foo="bar"}`,
	`up * down{foo="bar"}`:               `up{foo="bar"} * down{foo="bar"}`,
	`up{foo="bar"} * down{baz="fob"}`:    `up{foo="bar", baz="fob"} * down{foo="bar", baz="fob"}`,
	`up{foo="bar"} * down{foo!="bar2"}`:  `up{foo="bar", foo!="bar2"} * down{foo="bar", foo!="bar2"}`,
	`up{foo="bar"} * ignoring(foo) down`: `up{foo="bar"} * ignoring(foo) down`,
	`up{foo="bar", baz="fob", boo="far", faf="bob"} * ignoring(foo, baz) down`: `up{foo="bar", baz="fob", boo="far", faf="bob"} * ignoring(foo, baz) down{boo="far", faf="bob"}`,
	`up * ignoring(foo) down{foo="bar"}`:                                       `up * ignoring(foo) down{foo="bar"}`,
	`(up{foo="bar"} * down)`:                                                   `(up{foo="bar"} * down{foo="bar"})`,
	`((((up{foo="bar"} * down))))`:                                             `((((up{foo="bar"} * down{foo="bar"}))))`,
	`((((((up{foo="bar"})) * (((down)))))))`:                                   `((((((up{foo="bar"})) * (((down{foo="bar"})))))))`,
	`up{foo="bar"} * down * 3`:                                                 `up{foo="bar"} * down{foo="bar"} * 3`,
	`up * down{foo="bar"} * 3`:                                                 `up{foo="bar"} * down{foo="bar"} * 3`,
	`(up{foo="bar"} * down) * 3`:                                               `(up{foo="bar"} * down{foo="bar"}) * 3`,
	`(up * down{foo="bar"}) * 3`:                                               `(up{foo="bar"} * down{foo="bar"}) * 3`,
	`3 * (up{foo="bar"} * down)`:                                               `3 * (up{foo="bar"} * down{foo="bar"})`,
	`3 * (up * down{foo="bar"})`:                                               `3 * (up{foo="bar"} * down{foo="bar"})`,
	`3 * up{foo="bar"} * down`:                                                 `3 * up{foo="bar"} * down{foo="bar"}`,
	`3 * up * down{foo="bar"}`:                                                 `3 * up{foo="bar"} * down{foo="bar"}`,
	`up{foo="bar"} * 3 * down`:                                                 `up{foo="bar"} * 3 * down{foo="bar"}`,
	`up * 3 * down{foo="bar"}`:                                                 `up{foo="bar"} * 3 * down{foo="bar"}`,
	`(up{foo="bar"} * 3) * down`:                                               `(up{foo="bar"} * 3) * down{foo="bar"}`,
	`up{foo="bar"} * (3 * down)`:                                               `up{foo="bar"} * (3 * down{foo="bar"})`,
	`(up * 3) * down{foo="bar"}`:                                               `(up{foo="bar"} * 3) * down{foo="bar"}`,
	`up * (3 * down{foo="bar"})`:                                               `up{foo="bar"} * (3 * down{foo="bar"})`,
	`up * on(foo) down{foo="bar", baz="fob"}`:                                  `up{foo="bar"} * on(foo) down{foo="bar", baz="fob"}`,
	`up * on(foo, baz) down{foo="bar", baz="fob", boo="far", faf="bob"}`:       `up{foo="bar", baz="fob"} * on(foo, baz) down{foo="bar", baz="fob", boo="far", faf="bob"}`,
	`up{foo="bar"} * down * left`:                                              `up{foo="bar"} * down{foo="bar"} * left{foo="bar"}`,
	`up * down{foo="bar"} * left`:                                              `up{foo="bar"} * down{foo="bar"} * left{foo="bar"}`,
	`up * down * left{foo="bar"}`:                                              `up{foo="bar"} * down{foo="bar"} * left{foo="bar"}`,
	`vector(3) / up{foo!="bar2"} + down`:                                       `vector(3) / up{foo!="bar2"} + down{foo!="bar2"}`,
	`vector(3) / on(foo) up{foo!="bar2"} + down`:                               `vector(3) / on(foo) up{foo!="bar2"} + down{foo!="bar2"}`,
	`vector(3) / on(foo) up{foo!="bar2"} + ignoring(foo) down`:                 `vector(3) / on(foo) up{foo!="bar2"} + ignoring(foo) down`,
	`left / ignoring(foo) up{foo!="bar2"} + on(foo) down`:                      `left / ignoring(foo) up{foo!="bar2"} + on(foo) down`,
	`left + ignoring(foo) up{foo!="bar2"} / on(foo) down`:                      `left + ignoring(foo) up{foo!="bar2"} / on(foo) down{foo!="bar2"}`,
	`up and vector(3) / down{foo=~"bar"}`:                                      `up{foo=~"bar"} and vector(3) / down{foo=~"bar"}`,
	`up and vector(3) / ignoring(foo) down{foo=~"bar"}`:                        `up and vector(3) / ignoring(foo) down{foo=~"bar"}`,
	`(up and vector(3)) / ignoring(foo) down{foo=~"bar"}`:                      `(up and vector(3)) / ignoring(foo) down{foo=~"bar"}`,
	`up and vector(3) or down{foo=~"bar"}`:                                     `up and vector(3) or down{foo=~"bar"}`,
	`up{foo="bar"} or down`:                                                    `up{foo="bar"} or down`,
	`up{foo="bar"} unless down`:                                                `up{foo="bar"} unless down{foo="bar"}`,
	`up unless down{foo="bar"}`:                                                `up unless down{foo="bar"}`,
	`up{foo="bar"} unless down{baz="fob"}`:                                     `up{foo="bar"} unless down{foo="bar", baz="fob"}`,
	`{__name__=~"left_side.*"} == ignoring(env) right_side`:                    `{__name__=~"left_side.*"} == ignoring(env) right_side`,
	`abs(up{foo="bar"}) + sin(down) - left{baz="fob"}`:                         `abs(up{foo="bar", baz="fob"}) + sin(down{foo="bar", baz="fob"}) - left{foo="bar", baz="fob"}`,
	`up{foo="bar"} / round(down{baz="fob"}, 1)`:                                `up{foo="bar", baz="fob"} / round(down{foo="bar", baz="fob"}, 1)`,
	`rate(up{foo="bar"}[2m]) + delta(down{baz="fob"}[4m])`:                     `rate(up{foo="bar", baz="fob"}[2m]) + delta(down{foo="bar", baz="fob"}[4m])`,
	`up * -down{foo="bar"}`:                                                    `up{foo="bar"} * -down{foo="bar"}`,
	`up{foo="bar"} @ 1 + down @ 2`:                                             `up{foo="bar"} @ 1 + down{foo="bar"} @ 2`,
	`up{foo="bar"} @ 1 + down`:                                                 `up{foo="bar"} @ 1 + down{foo="bar"}`,
	`minute() * down{baz="fob"}`:                                               `minute() * down{baz="fob"}`,
	`minute(up{foo="bar"}) * down{baz="fob"}`:                                  `minute(up{foo="bar", baz="fob"}) * down{foo="bar", baz="fob"}`,
	`round(up{foo="bar"}) * down{baz="fob"}`:                                   `round(up{foo="bar", baz="fob"}) * down{foo="bar", baz="fob"}`,
	`round(up{foo="bar"}, 1) * down{baz="fob"}`:                                `round(up{foo="bar", baz="fob"}, 1) * down{foo="bar", baz="fob"}`,

	// Subqueries
	`min_over_time(rate(up{foo="bar"}[5m])[30m:1m]) + min_over_time(rate(down[5m])[30m:1m])`: `min_over_time(rate(up{foo="bar"}[5m])[30m:1m]) + min_over_time(rate(down{foo="bar"}[5m])[30m:1m])`,

	// Aggregations
	`sum(up) / sum(down)`:                                                                                  `sum(up) / sum(down)`,
	`sum(up{foo!="bar2"}) / sum(down)`:                                                                     `sum(up{foo!="bar2"}) / sum(down)`,
	`sum by (foo) (up) / sum by (foo) (down)`:                                                              `sum by (foo) (up) / sum by (foo) (down)`,
	`sum by (foo) (up{foo!="bar2"}) / sum by (foo) (down)`:                                                 `sum by (foo) (up{foo!="bar2"}) / sum by (foo) (down{foo!="bar2"})`,
	`sum by (foo) (up) / sum by (foo) (down{boo="far"})`:                                                   `sum by (foo) (up) / sum by (foo) (down{boo="far"})`,
	`sum by (foo) (up{foo!="bar2", boo="far"}) / sum by (foo) (down)`:                                      `sum by (foo) (up{foo!="bar2", boo="far"}) / sum by (foo) (down{foo!="bar2"})`,
	`sum by (foo) (up) / sum(down)`:                                                                        `sum by (foo) (up) / sum(down)`,
	`sum by (foo) (up{foo!="bar2"}) / sum(down)`:                                                           `sum by (foo) (up{foo!="bar2"}) / sum(down)`,
	`sum by (foo) (up{foo!="bar2"}) / sum by (foo) (down{boo="far"})`:                                      `sum by (foo) (up{foo!="bar2"}) / sum by (foo) (down{foo!="bar2", boo="far"})`,
	`sum by (foo) (up{foo!="bar2"}) / sum by (boo) (down{boo="far"})`:                                      `sum by (foo) (up{foo!="bar2"}) / sum by (boo) (down{boo="far"})`,
	`sum by (foo, boo) (up{foo!="bar2"}) / sum by (foo, boo) (down{boo="far"})`:                            `sum by (foo, boo) (up{foo!="bar2", boo="far"}) / sum by (foo, boo) (down{foo!="bar2", boo="far"})`,
	`sum by (foo, boo) (up{foo!="bar2"}) / sum by (foo, soo) (down{boo="far"})`:                            `sum by (foo, boo) (up{foo!="bar2"}) / sum by (foo, soo) (down{foo!="bar2", boo="far"})`,
	`sum by (foo, boo) (up{foo!="bar2"}) / sum by (boo, soo) (down{boo="far"})`:                            `sum by (foo, boo) (up{foo!="bar2", boo="far"}) / sum by (boo, soo) (down{boo="far"})`,
	`sum by (boo) (up) / sum without (foo) (down{foo!="bar2", boo="far"})`:                                 `sum by (boo) (up{boo="far"}) / sum without (foo) (down{foo!="bar2", boo="far"})`,
	`sum without (foo) (up) / sum without (foo) (down{foo!="bar2", boo="far"})`:                            `sum without (foo) (up{boo="far"}) / sum without (foo) (down{foo!="bar2", boo="far"})`,
	`sum without (foo) (up{foo="bar", soo="sar"}) / sum without (foo) (down{foo!="bar2", boo="far"})`:      `sum without (foo) (up{foo="bar", soo="sar", boo="far"}) / sum without (foo) (down{foo!="bar2", boo="far", soo="sar"})`,
	`sum without (soo) (up{foo="bar", soo="sar"}) / sum without (foo) (down{foo!="bar2", boo="far"})`:      `sum without (soo) (up{foo="bar", soo="sar", boo="far"}) / sum without (foo) (down{foo!="bar2", boo="far"})`,
	`sum without (soo, boo) (up{foo="bar", soo="sar"}) / sum without (foo) (down{foo!="bar2", boo="far"})`: `sum without (soo, boo) (up{foo="bar", soo="sar"}) / sum without (foo) (down{foo!="bar2", boo="far"})`,
	`up * on(foo) sum(down{foo="bar", baz="fob"})`:                                                         `up * on(foo) sum(down{foo="bar", baz="fob"})`,
	`up * on(foo) sum by (foo) (down{foo="bar", baz="fob"})`:                                               `up{foo="bar"} * on(foo) sum by (foo) (down{foo="bar", baz="fob"})`,
	`up * on(foo) sum by (baz) (down{foo="bar", baz="fob"})`:                                               `up * on(foo) sum by (baz) (down{foo="bar", baz="fob"})`,
	`up * ignoring(foo) sum by (baz) (down{foo="bar", baz="fob"})`:                                         `up{baz="fob"} * ignoring(foo) sum by (baz) (down{foo="bar", baz="fob"})`,
	`up * ignoring(foo) sum without (baz) (down{foo="bar", baz="fob"})`:                                    `up * ignoring(foo) sum without (baz) (down{foo="bar", baz="fob"})`,
	`up{soo="sar"} * ignoring(foo) sum without (baz) (down{foo="bar", baz="fob"})`:                         `up{soo="sar"} * ignoring(foo) sum without (baz) (down{foo="bar", baz="fob", soo="sar"})`,
	`topk by (foo) (5, up{foo="bar"}) / bottomk by (baz) (5, down{baz="fob"})`:                             `topk by (foo) (5, up{foo="bar"}) / bottomk by (baz) (5, down{baz="fob"})`,
	`topk by (foo) (5, up{foo="bar"}) / bottomk by (foo) (5, down{baz="fob"})`:                             `topk by (foo) (5, up{foo="bar"}) / bottomk by (foo) (5, down{foo="bar", baz="fob"})`,
	`sum by (foo) (abs(up{foo="bar"})) / sum by (foo) (sin(down))`:                                         `sum by (foo) (abs(up{foo="bar"})) / sum by (foo) (sin(down{foo="bar"}))`,
	`max by (baz) (avg by (foo, baz) (up)) / down{foo="bar"}`:                                              `max by (baz) (avg by (foo, baz) (up)) / down{foo="bar"}`,
	`max by (foo) (avg by (foo, baz) (up{foo="bar"})) / down`:                                              `max by (foo) (avg by (foo, baz) (up{foo="bar"})) / down{foo="bar"}`,
	`max by (foo) (avg by (foo, baz) (up)) / down{foo="bar"}`:                                              `max by (foo) (avg by (foo, baz) (up{foo="bar"})) / down{foo="bar"}`,
	`max by (foo, baz) (avg by (foo) (up)) / down{foo="bar"}`:                                              `max by (foo, baz) (avg by (foo) (up{foo="bar"})) / down{foo="bar"}`,
	`max without (foo, baz) (avg without (foo) (up)) / down{foo="bar", baz="fob", soo="sar"}`:              `max without (foo, baz) (avg without (foo) (up{soo="sar"})) / down{foo="bar", baz="fob", soo="sar"}`,
	`max by (foo, baz) (avg without (foo) (up)) / down{foo="bar", baz="fob"}`:                              `max by (foo, baz) (avg without (foo) (up{baz="fob"})) / down{foo="bar", baz="fob"}`,
	`max without (baz) (avg by (foo, baz) (up)) / down{foo="bar", baz="fob"}`:                              `max without (baz) (avg by (foo, baz) (up{foo="bar"})) / down{foo="bar", baz="fob"}`,

	// Conflicting matchers should be allowed to propagate. They'd produce empty results anyway so might as well not fetch the data for the individual selectors.
	`up{foo="bar"} + up{foo="bar2"}`:                                     `up{foo="bar", foo="bar2"} + up{foo="bar", foo="bar2"}`,
	`sum by (foo) (up{foo="bar"}) + sum by (foo) (up{foo="bar2"})`:       `sum by (foo) (up{foo="bar", foo="bar2"}) + sum by (foo) (up{foo="bar", foo="bar2"})`,
	`sum without (x) (up{foo="bar"}) + sum without (x) (up{foo="bar2"})`: `sum without (x) (up{foo="bar", foo="bar2"}) + sum without (x) (up{foo="bar", foo="bar2"})`,
	// Note that they won't propagate when that label is excluded from the grouping.
	`sum by (x) (up{foo="bar"}) + sum by (x) (up{foo="bar2"})`:               `sum by (x) (up{foo="bar"}) + sum by (x) (up{foo="bar2"})`,
	`sum without (foo) (up{foo="bar"}) + sum without (foo) (up{foo="bar2"})`: `sum without (foo) (up{foo="bar"}) + sum without (foo) (up{foo="bar2"})`,

	// Not supported
	`scalar(up{foo="bar"} * down)`:                                       `scalar(up{foo="bar"} * down{foo="bar"})`,
	`scalar(up{foo="bar"}) * down`:                                       `scalar(up{foo="bar"}) * down`,
	`scalar(up) * down{foo="bar"}`:                                       `scalar(up) * down{foo="bar"}`,
	`absent(up{foo="bar99"}) + down{baz="fob"}`:                          `absent(up{foo="bar99"}) + down{baz="fob"}`,
	`absent(up{foo="bar99"}) + absent(down{baz="fob99"})`:                `absent(up{foo="bar99"}) + absent(down{baz="fob99"})`,
	`absent_over_time(up{foo="bar99"}[5m]) + absent_over_time(down[5m])`: `absent_over_time(up{foo="bar99"}[5m]) + absent_over_time(down[5m])`,
	`label_join(up{foo="bar"}, "joint", "-", "boo", "faf") + label_join(down{baz="fob"}, "joint", "-", "boo", "faf")`:       `label_join(up{foo="bar"}, "joint", "-", "boo", "faf") + label_join(down{baz="fob"}, "joint", "-", "boo", "faf")`,
	`label_replace(up{foo="bar"}, "zoo", "$1", "faf", "(.*)") + label_replace(down{baz="fob"}, "zoo", "$1", "faf", "(.*)")`: `label_replace(up{foo="bar"}, "zoo", "$1", "faf", "(.*)") + label_replace(down{baz="fob"}, "zoo", "$1", "faf", "(.*)")`,
	`info(up{foo="bar"}) + info(down{baz="fob"})`: `info(up{foo="bar"}) + info(down{baz="fob"})`,

	// sort_by_label() and sort_by_label_desc() keep all labels and give the same order to the series that are left, so matchers propagate through them.
	`sort_by_label(up{foo="bar"}, "boo") + sort_by_label_desc(down{baz="fob"}, "faf")`: `sort_by_label(up{foo="bar", baz="fob"}, "boo") + sort_by_label_desc(down{baz="fob", foo="bar"}, "faf")`,
	`sort_by_label(up{foo="bar"} * down, "boo") / left`:                                `sort_by_label(up{foo="bar"} * down{foo="bar"}, "boo") / left{foo="bar"}`,
	`up{foo="bar"} + (sort_by_label(left, "boo") * on() group_left() threshold)`:       `up{foo="bar"} + (sort_by_label(left{foo="bar"}, "boo") * on() group_left() threshold)`,
	// sort() and sort_desc() can give a different order to series with equal values when the input changes, so matchers don't propagate through them.
	`sort(up{foo="bar"}) + sort_desc(down{baz="fob"})`: `sort(up{foo="bar"}) + sort_desc(down{baz="fob"})`,
	`sort(up{foo="bar"} * down) / left`:                `sort(up{foo="bar"} * down{foo="bar"}) / left`,

	// Ensure matchers are propagated across different kinds of nested expressions.

	// Propagating matchers from the LHS of an "and on" into the RHS, inside a count() without grouping.
	// "soo" is intentionally outside the on() label set so it does not propagate back to the LHS.
	`count(up{foo="bar", baz="fob"} and on (foo, baz, boo, faf) down == 1)`:       `count(up{foo="bar", baz="fob"} and on (foo, baz, boo, faf) down{foo="bar", baz="fob"} == 1)`,
	`count(up{foo="bar", baz="fob"} and on (foo, baz, boo) left{soo="sar"} == 1)`: `count(up{foo="bar", baz="fob"} and on (foo, baz, boo) left{soo="sar", foo="bar", baz="fob"} == 1)`,
	// Single expression where the root is a BinaryExpr.
	`count(up{foo="bar", baz="fob"} and on (foo, baz, boo, faf) down == 1) / count(up{foo="bar", baz="fob"} and on (foo, baz, boo) left{soo="sar"} == 1) == 1`: `count(up{foo="bar", baz="fob"} and on (foo, baz, boo, faf) down{foo="bar", baz="fob"} == 1) / count(up{foo="bar", baz="fob"} and on (foo, baz, boo) left{soo="sar", foo="bar", baz="fob"} == 1) == 1`,
	// Propagation should work inside LOR arms even when or is the root or nested.
	// (Matchers cannot propagate across an `or`, but inner BinaryExprs within each arm should still be processed.)
	`(up{foo="bar"} * down) or left`:                      `(up{foo="bar"} * down{foo="bar"}) or left`,
	`up{foo="bar"} / ((left * down) or right{baz="fob"})`: `up{foo="bar"} / ((left * down) or right{baz="fob"})`,
	// Propagation should work inside unsupported Call args when the Call is nested in a BinaryExpr.
	`scalar(up{foo="bar"} * down) / left`: `scalar(up{foo="bar"} * down{foo="bar"}) / left`,
	`info(up{foo="bar"} * down) / left`:   `info(up{foo="bar"} * down{foo="bar"}) / left`,
	// Matchers from outside a binary expression with on() or ignoring() should only propagate into it on the labels whose values are kept in the result:
	// the matching labels on the "one" side (here threshold has no foo label but still matches), and all labels except the included ones on the "many" side.
	`up{foo="bar"} + (left * on() group_left() threshold)`:                 `up{foo="bar"} + (left{foo="bar"} * on() group_left() threshold)`,
	`(left * on() group_left() threshold) + up{foo="bar"}`:                 `(left{foo="bar"} * on() group_left() threshold) + up{foo="bar"}`,
	`up{foo="bar"} + (info(left) * on() group_left() threshold)`:           `up{foo="bar"} + (info(left) * on() group_left() threshold)`,
	`up{foo="bar"} + (left * on(foo) group_left() down)`:                   `up{foo="bar"} + (left{foo="bar"} * on(foo) group_left() down{foo="bar"})`,
	`up{foo="bar"} + (left * on(baz) group_left() down)`:                   `up{foo="bar"} + (left{foo="bar"} * on(baz) group_left() down)`,
	`up{foo="bar"} + (down * on(baz) group_right() left)`:                  `up{foo="bar"} + (down * on(baz) group_right() left{foo="bar"})`,
	`up{foo="bar"} + (left * on(baz) group_left(foo) down)`:                `up{foo="bar"} + (left * on(baz) group_left(foo) down{foo="bar"})`,
	`up{boo="far"} + (left * on(baz) group_left(foo) down)`:                `up{boo="far"} + (left{boo="far"} * on(baz) group_left(foo) down)`,
	`left{foo="bar"} + (up * ignoring(foo) group_left(foo) down)`:          `left{foo="bar"} + (up * ignoring(foo) group_left(foo) down{foo="bar"})`,
	`up{foo="bar"} + (left * on(baz) down)`:                                `up{foo="bar"} + (left * on(baz) down)`,
	`up{foo="bar", baz="fob"} + (left * ignoring(foo) group_left() down)`:  `up{foo="bar", baz="fob"} + (left{foo="bar", baz="fob"} * ignoring(foo) group_left() down{baz="fob"})`,
	`up{foo="bar", baz="fob"} + (down * ignoring(foo) group_right() left)`: `up{foo="bar", baz="fob"} + (down{baz="fob"} * ignoring(foo) group_right() left{foo="bar", baz="fob"})`,
	// `and` and `unless` keep all labels of the left-hand side, so only their right-hand side is limited to the matching labels.
	`up{foo="bar"} + (left and on() threshold)`:                   `up{foo="bar"} + (left{foo="bar"} and on() threshold)`,
	`up{foo="bar"} + (left and on(baz) down)`:                     `up{foo="bar"} + (left{foo="bar"} and on(baz) down)`,
	`up{foo="bar", baz="fob"} + (left and ignoring(foo) down)`:    `up{foo="bar", baz="fob"} + (left{foo="bar", baz="fob"} and ignoring(foo) down{baz="fob"})`,
	`up{foo="bar"} + (left unless on() threshold)`:                `up{foo="bar"} + (left{foo="bar"} unless on() threshold)`,
	`up{foo="bar", baz="fob"} + (left unless ignoring(foo) down)`: `up{foo="bar", baz="fob"} + (left{foo="bar", baz="fob"} unless ignoring(foo) down{baz="fob"})`,
	// Without on() or ignoring(), `and` and `unless` match on all labels, so matchers propagate into both sides.
	`up{foo="bar"} + (left and down)`:    `up{foo="bar"} + (left{foo="bar"} and down{foo="bar"})`,
	`(up{foo="bar"} and down) + left`:    `(up{foo="bar"} and down{foo="bar"}) + left{foo="bar"}`,
	`up{foo="bar"} + (left unless down)`: `up{foo="bar"} + (left{foo="bar"} unless down{foo="bar"})`,
	// Matchers from one side of a binary expression should only propagate outwards if they also hold for its result, including when the other side has no vector selectors.
	`up{foo="bar"} + ignoring(foo) (info(left) * on() group_left() threshold{baz!~"fob.*"})`: `up{foo="bar"} + ignoring(foo) (info(left) * on() group_left() threshold{baz!~"fob.*"})`,
	`up + (info(left) unless down{foo="bar"})`:                                               `up + (info(left) unless down{foo="bar"})`,
	`(info(up) * on(foo) group_left() down{foo="bar"}) + left`:                               `(info(up) * on(foo) group_left() down{foo="bar"}) + left{foo="bar"}`,
	`(up{foo="bar"} * on(baz) group_left() info(down)) + left`:                               `(up{foo="bar"} * on(baz) group_left() info(down)) + left{foo="bar"}`,
	// Matchers from the side of a binary expression whose labels are kept in its result also propagate outwards.
	`(up{foo="bar"} * on(baz) group_left() down) + left`:    `(up{foo="bar"} * on(baz) group_left() down) + left{foo="bar"}`,
	`left + (down * on(baz) group_right() up{foo="bar"})`:   `left{foo="bar"} + (down * on(baz) group_right() up{foo="bar"})`,
	`(up{foo="bar"} * on(baz) group_left(foo) down) + left`: `(up{foo="bar"} * on(baz) group_left(foo) down) + left`,
	`(up * on(baz) group_left(boo) down{boo="far"}) + left`: `(up * on(baz) group_left(boo) down{boo="far"}) + left{boo="far"}`,
	`(up * on(baz) group_left(boo) down{faf="bob"}) + left`: `(up * on(baz) group_left(boo) down{faf="bob"}) + left`,
	`(up{foo="bar"} and on(baz) down) + left`:               `(up{foo="bar"} and on(baz) down) + left{foo="bar"}`,
	`(up{foo="bar"} unless on(baz) down) + left`:            `(up{foo="bar"} unless on(baz) down) + left{foo="bar"}`,
	`(up unless on(baz) down{foo="bar"}) + left`:            `(up unless on(baz) down{foo="bar"}) + left`,
	`(up{foo="bar"} * on(baz) down) + left`:                 `(up{foo="bar"} * on(baz) down) + left`,
	// Functions and aggregations that remove or set a label. A matcher on such a label must not propagate into the input of
	// the function or aggregation, as the input series don't have the value of the label in the result, and the matchers
	// of the input on this label must not propagate outwards, as they don't hold for the result. Matchers on other labels
	// still propagate in both directions.
	// histogram_quantile, histogram_fraction and histogram_quantiles remove the le label.
	`histogram_quantile(0.1, req_bucket) * cap{job="a", le!="0.5"}`:                   `histogram_quantile(0.1, req_bucket{job="a"}) * cap{job="a", le!="0.5"}`,
	`cap{job="a", le!="0.5"} * on(job, le) histogram_quantile(0.1, req_bucket)`:       `cap{job="a", le!="0.5"} * on(job, le) histogram_quantile(0.1, req_bucket{job="a"})`,
	`histogram_quantile(0.1, req_bucket{job="a", le=~".+"}) * cap`:                    `histogram_quantile(0.1, req_bucket{job="a", le=~".+"}) * cap{job="a"}`,
	`histogram_fraction(0, 0.5, req_bucket) * cap{job="a", le!="0.5"}`:                `histogram_fraction(0, 0.5, req_bucket{job="a"}) * cap{job="a", le!="0.5"}`,
	`histogram_quantiles(req_bucket, "q", 0.1) * on(job, le) cap{job="a", le!="0.5"}`: `histogram_quantiles(req_bucket{job="a"}, "q", 0.1) * on(job, le) cap{job="a", le!="0.5"}`,
	// histogram_quantiles also sets its destination label.
	`histogram_quantiles(req_bucket, "q", 0.5) * on(job, q) quantile{job="a", q="0.5"}`: `histogram_quantiles(req_bucket{job="a"}, "q", 0.5) * on(job, q) quantile{job="a", q="0.5"}`,
	`quantile{job="a", q="0.5"} / on(job, q) histogram_quantiles(req_bucket, "q", 0.5)`: `quantile{job="a", q="0.5"} / on(job, q) histogram_quantiles(req_bucket{job="a"}, "q", 0.5)`,
	`histogram_quantiles(req_bucket{job="a", q=""}, "q", 0.5) * on(job, q) quantile`:    `histogram_quantiles(req_bucket{job="a", q=""}, "q", 0.5) * on(job, q) quantile{job="a"}`,
	// count_values sets its label to the sample value.
	`count_values without (instance) ("value", pods) * on(job, value) val{job="a", value="1"}`: `count_values without (instance) ("value", pods{job="a"}) * on(job, value) val{job="a", value="1"}`,
	`val{job="a", value="1"} * on(job, value) count_values without (instance) ("value", pods)`: `val{job="a", value="1"} * on(job, value) count_values without (instance) ("value", pods{job="a"})`,
	`count_values without (instance) ("value", pods{job="a", value=""}) * on(job, value) val`:  `count_values without (instance) ("value", pods{job="a", value=""}) * on(job, value) val{job="a"}`,
	// Matchers on labels that the functions and aggregations keep propagate in both directions.
	`histogram_quantile(0.1, req_bucket) * cap{job="a"}`:                            `histogram_quantile(0.1, req_bucket{job="a"}) * cap{job="a"}`,
	`histogram_quantile(0.1, req_bucket{job="a"}) * cap`:                            `histogram_quantile(0.1, req_bucket{job="a"}) * cap{job="a"}`,
	`histogram_fraction(0, 0.5, req_bucket) * cap{job="a"}`:                         `histogram_fraction(0, 0.5, req_bucket{job="a"}) * cap{job="a"}`,
	`histogram_fraction(0, 0.5, req_bucket{job="a"}) * cap`:                         `histogram_fraction(0, 0.5, req_bucket{job="a"}) * cap{job="a"}`,
	`histogram_quantiles(req_bucket, "q", 0.5) * on(job, q) quantile{job="a"}`:      `histogram_quantiles(req_bucket{job="a"}, "q", 0.5) * on(job, q) quantile{job="a"}`,
	`histogram_quantiles(req_bucket{job="a"}, "q", 0.5) * on(job, q) quantile`:      `histogram_quantiles(req_bucket{job="a"}, "q", 0.5) * on(job, q) quantile{job="a"}`,
	`count_values without (instance) ("value", pods) * on(job, value) val{job="a"}`: `count_values without (instance) ("value", pods{job="a"}) * on(job, value) val{job="a"}`,
	`count_values without (instance) ("value", pods{job="a"}) * on(job, value) val`: `count_values without (instance) ("value", pods{job="a"}) * on(job, value) val{job="a"}`,
}

// These test cases are only used in TestPropagateMatchers, so the metrics and labels can be freely chosen independently of the data loaded in TestPropagateMatchersWithData. Running them in TestPropagateMatchersWithData would be pointless as the results would be empty anyway.
var testCasesPropagateMatchersWithoutData = map[string]string{
	// Ensure that internal matchers are not propagated, as they are not actual labels on the data.
	`up{__query_shard__="bar"} + up{__query_shard__="bar2"}`:                                     `up{__query_shard__="bar"} + up{__query_shard__="bar2"}`,
	`sum without (x) (up{__query_shard__="bar"}) + sum without (x) (up{__query_shard__="bar2"})`: `sum without (x) (up{__query_shard__="bar"}) + sum without (x) (up{__query_shard__="bar2"})`,

	// Check more complicated cases based on real world queries.
	`count(kube_pod_container_info{pod=~"a|b|c", namespace="ns"} and on (cluster, namespace, pod, container) kube_pod_container_status_ready == 1)`:                                                                                                                                                 `count(kube_pod_container_info{pod=~"a|b|c", namespace="ns"} and on (cluster, namespace, pod, container) kube_pod_container_status_ready{pod=~"a|b|c", namespace="ns"} == 1)`,
	`count(kube_pod_container_info{pod=~"a|b|c", namespace="ns"} and on (cluster, namespace, pod) kube_pod_status_phase{phase!~"x|y|z"} == 1)`:                                                                                                                                                      `count(kube_pod_container_info{pod=~"a|b|c", namespace="ns"} and on (cluster, namespace, pod) kube_pod_status_phase{phase!~"x|y|z", pod=~"a|b|c", namespace="ns"} == 1)`,
	`count(kube_pod_container_info{pod=~"a|b|c", namespace="ns"} and on (cluster, namespace, pod, container) kube_pod_container_status_ready == 1) / count(kube_pod_container_info{pod=~"a|b|c", namespace="ns"} and on (cluster, namespace, pod) kube_pod_status_phase{phase!~"x|y|z"} == 1) == 1`: `count(kube_pod_container_info{pod=~"a|b|c", namespace="ns"} and on (cluster, namespace, pod, container) kube_pod_container_status_ready{pod=~"a|b|c", namespace="ns"} == 1) / count(kube_pod_container_info{pod=~"a|b|c", namespace="ns"} and on (cluster, namespace, pod) kube_pod_status_phase{phase!~"x|y|z", pod=~"a|b|c", namespace="ns"} == 1) == 1`,
}

// These test cases use binary operations with fill modifiers. They run in TestPropagateMatchersWithFillData on data where
// some series exist on only one side, so that the fill value is used, and in TestPropagateMatchers.
var testCasesPropagateMatchersWithFillData = map[string]string{
	// fill_right uses the fill value in place of the missing RHS for every LHS series without a match, so RHS matchers must
	// not narrow the LHS. LHS matchers must not narrow the RHS either, as that would hide the error for duplicate series in a
	// right-side match group without a match, which is returned when a fill modifier is set.
	`up{foo="bar"} + fill_right(0) down`:                          `up{foo="bar"} + fill_right(0) down`,
	`up + fill_right(0) down{foo="bar"}`:                          `up + fill_right(0) down{foo="bar"}`,
	`up{foo="bar", baz="fob"} + ignoring(foo) fill_right(0) down`: `up{foo="bar", baz="fob"} + ignoring(foo) fill_right(0) down`,
	// fill_left preserves all right-side series because each series can produce output.
	`up + fill_left(0) down{foo="bar"}`: `up{foo="bar"} + fill_left(0) down{foo="bar"}`,
	`up{foo="bar"} + fill_left(0) down`: `up{foo="bar"} + fill_left(0) down`,
	// fill preserves both sides because every series can produce output.
	`up{foo="bar"} + fill(0) down`: `up{foo="bar"} + fill(0) down`,
	`up + fill(0) down{foo="bar"}`: `up + fill(0) down{foo="bar"}`,
	// fill_right uses the fill value in place of the missing RHS for LHS series without a match, so RHS matchers do not hold for the result and must not propagate outwards.
	`up + (info(left) + fill_right(0) down{foo="bar"})`: `up + (info(left) + fill_right(0) down{foo="bar"})`,
	// fill_right keeps the LHS labels of every result series, so LHS matchers still propagate outwards.
	`(up{foo="bar"} + fill_right(0) down) + left`: `(up{foo="bar"} + fill_right(0) down) + left{foo="bar"}`,
	// Series that exist on only one side: up{foo="bar4"} has no match, so fill_right uses the fill value for it, and
	// down{foo="bar3"} has no match, so fill_left uses the fill value for it.
	`(up{foo=~"bar|bar4"} + fill_right(0) down) + left`:                                `(up{foo=~"bar|bar4"} + fill_right(0) down) + left{foo=~"bar|bar4"}`,
	`(up{foo=~"bar|bar4", baz=~"fob|fob4"} + ignoring(foo) fill_right(0) down) + left`: `(up{foo=~"bar|bar4", baz=~"fob|fob4"} + ignoring(foo) fill_right(0) down) + left{baz=~"fob|fob4"}`,
	`(up{foo=~"bar|bar4"} > fill_right(0) down) + left`:                                `(up{foo=~"bar|bar4"} > fill_right(0) down) + left{foo=~"bar|bar4"}`,
	`up + fill_left(0) down{foo=~"bar|bar3"}`:                                          `up{foo=~"bar|bar3"} + fill_left(0) down{foo=~"bar|bar3"}`,
	`(up + fill_left(0) down{foo=~"bar|bar3"}) + left`:                                 `(up{foo=~"bar|bar3"} + fill_left(0) down{foo=~"bar|bar3"}) + left{foo=~"bar|bar3"}`,
	// Matchers from outside a binary operation with a fill modifier must not change which series have a match, as that
	// changes the series that the fill value is used for.
	`(up + on(foo) fill_left(0) down) and on(baz) left{baz!="fob2"}`: `(up + on(foo) fill_left(0) down) and on(baz) left{baz!="fob2"}`,
	`(up + fill_left(0) down) and left{foo!="bar2"}`:                 `(up{foo!="bar2"} + fill_left(0) down{foo!="bar2"}) and left{foo!="bar2"}`,
}

// TestPropagateMatchers tests that queries are rewritten as expected, without running it on sample data.
func TestPropagateMatchers(t *testing.T) {
	ctx := context.Background()

	testCasesPropagateMatchers := make(map[string]string)
	for k, v := range testCasesPropagateMatchersWithData {
		testCasesPropagateMatchers[k] = v
	}
	for k, v := range testCasesPropagateMatchersWithoutData {
		testCasesPropagateMatchers[k] = v
	}
	for k, v := range testCasesPropagateMatchersWithFillData {
		testCasesPropagateMatchers[k] = v
	}

	for input, expected := range testCasesPropagateMatchers {
		t.Run(input, func(t *testing.T) {
			// We parse the expressions and compare them as strings below so we don't have to worry about formatting in the test cases.
			expectedExpr, err := promqlext.NewPromQLParser().ParseExpr(expected)
			require.NoError(t, err)

			reg, outputExpr := runASTOptimizationPass(t, ctx, input, func(reg prometheus.Registerer) optimize.ASTOptimizationPass {
				return ast.NewPropagateMatchers(reg)
			})

			require.Equal(t, expectedExpr.String(), outputExpr.String())
			expectedChanged := 0
			if input != expected {
				expectedChanged = 1
			}
			checkPropagateMatchersMetrics(t, reg, 1, expectedChanged)
		})
	}
}

// TestPropagateMatchersWithInvalidArguments tests that the pass returns an error for arguments that the parser doesn't
// allow, so these expressions can only come from code that builds or changes an expression.
func TestPropagateMatchersWithInvalidArguments(t *testing.T) {
	testCases := map[string]struct {
		query       string
		change      func(expr *parser.BinaryExpr)
		expectedErr string
	}{
		"count_values with a parameter that isn't a string literal": {
			query: `count_values("value", foo) + bar`,
			change: func(expr *parser.BinaryExpr) {
				expr.LHS.(*parser.AggregateExpr).Param = &parser.NumberLiteral{Val: 1}
			},
			expectedErr: "expected a string literal parameter for count_values, got 1",
		},
		"histogram_quantiles with fewer than 2 arguments": {
			query: `histogram_quantiles(foo, "quantile", 0.5) + bar`,
			change: func(expr *parser.BinaryExpr) {
				call := expr.LHS.(*parser.Call)
				call.Args = call.Args[:1]
			},
			expectedErr: "expected at least 2 arguments for histogram_quantiles, got 1",
		},
		"histogram_quantiles with a destination label that isn't a string literal": {
			query: `histogram_quantiles(foo, "quantile", 0.5) + bar`,
			change: func(expr *parser.BinaryExpr) {
				expr.LHS.(*parser.Call).Args[1] = &parser.NumberLiteral{Val: 1}
			},
			expectedErr: "expected a string literal destination label for histogram_quantiles, got 1",
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			expr, err := promqlext.NewPromQLParser().ParseExpr(testCase.query)
			require.NoError(t, err)
			testCase.change(expr.(*parser.BinaryExpr))

			_, err = ast.NewPropagateMatchers(prometheus.NewPedanticRegistry()).Apply(context.Background(), expr, nil)
			require.EqualError(t, err, testCase.expectedErr)
		})
	}
}

func checkPropagateMatchersMetrics(t *testing.T, g prometheus.Gatherer, expectedTotal, expectedChanged int) {
	const metricNameTotal = "cortex_mimir_query_engine_propagate_matchers_attempted_total"
	const metricNameChanged = "cortex_mimir_query_engine_propagate_matchers_rewritten_total"
	expectedMetrics := fmt.Sprintf(`# HELP %[1]v Total number of queries that the optimization pass has attempted to rewrite by propagating matchers.
# TYPE %[1]v counter
%[1]v %[2]v
# HELP %[3]v Total number of queries where the optimization pass has rewritten the query by propagating matchers.
# TYPE %[3]v counter
%[3]v %[4]v
`, metricNameTotal, expectedTotal, metricNameChanged, expectedChanged)
	require.NoError(t, testutil.GatherAndCompare(g, strings.NewReader(expectedMetrics), metricNameTotal, metricNameChanged))
}

// TestPropagateMatchersWithData tests that the rewritten query produces the same results as the original one on sample data.
func TestPropagateMatchersWithData(t *testing.T) {
	testASTOptimizationPassWithData(t, `
		load 1m
			up{foo="bar",baz="fob",boo="far",faf="bob"} 0+1x<num samples>
			down{foo="bar",baz="fob",boo="far",faf="bob"} 0+2x<num samples>
			left{foo="bar",baz="fob",boo="far",faf="bob"} 0+3x<num samples>
			right{foo="bar",baz="fob",boo="far",faf="bob"} 0+4x<num samples>
			up{foo="bar2",baz="fob2",boo="far2",faf="bob2"} 0+5x<num samples>
			down{foo="bar2",baz="fob2",boo="far2",faf="bob2"} 0+6x<num samples>
			left{foo="bar2",baz="fob2",boo="far2",faf="bob2"} 0+7x<num samples>
			right{foo="bar2",baz="fob2",boo="far2",faf="bob2"} 0+8x<num samples>
			threshold 0+9x<num samples>
			req_bucket{job="a", le="0.5"} 1+0x<num samples>
			req_bucket{job="a", le="1"} 4+0x<num samples>
			req_bucket{job="a", le="+Inf"} 5+0x<num samples>
			req_bucket{job="b", le="0.5"} 2+0x<num samples>
			req_bucket{job="b", le="1"} 3+0x<num samples>
			req_bucket{job="b", le="+Inf"} 4+0x<num samples>
			cap{job="a"} 1+0x<num samples>
			cap{job="b"} 2+0x<num samples>
			quantile{job="a", q="0.5"} 1+0x<num samples>
			quantile{job="b", q="0.5"} 2+0x<num samples>
			pods{job="a", instance="i1"} 1+0x<num samples>
			pods{job="a", instance="i2"} 2+0x<num samples>
			pods{job="b", instance="i1"} 1+0x<num samples>
			val{job="a", value="1"} 1+0x<num samples>
			val{job="b", value="1"} 2+0x<num samples>
	`, testCasesPropagateMatchersWithData)
}

// TestPropagateMatchersWithFillData tests that the rewritten query produces the same results as the original one for
// binary operations with fill modifiers, on data where some series exist on only one side.
func TestPropagateMatchersWithFillData(t *testing.T) {
	testASTOptimizationPassWithData(t, `
		load 1m
			up{foo="bar",baz="fob"} 0+1x<num samples>
			down{foo="bar",baz="fob"} 0+2x<num samples>
			left{foo="bar",baz="fob"} 0+3x<num samples>
			up{foo="bar2",baz="fob2"} 0+4x<num samples>
			down{foo="bar2",baz="fob2"} 0+5x<num samples>
			left{foo="bar2",baz="fob2"} 0+6x<num samples>
			down{foo="bar3",baz="fob3"} 0+7x<num samples>
			left{foo="bar3",baz="fob3"} 0+8x<num samples>
			up{foo="bar4",baz="fob4"} 0+9x<num samples>
			left{foo="bar4",baz="fob4"} 0+10x<num samples>
	`, testCasesPropagateMatchersWithFillData)
}

func TestFunctionsForVectorSelectorArgumentIndex(t *testing.T) {
	allowedValueTypes := []parser.ValueType{
		parser.ValueTypeVector,
		parser.ValueTypeMatrix,
	}
	for name, f := range parser.Functions {
		t.Run(name, func(t *testing.T) {
			i, err := ast.VectorSelectorArgumentIndex(f.Name)
			require.NoError(t, err)
			if i < 0 {
				return
			}
			require.Contains(t, allowedValueTypes, f.ArgTypes[i])
			require.Contains(t, allowedValueTypes, f.ReturnType)
		})
	}
}

// TestPropagateMatchersWithEqualValues tests that the rewritten query produces the same results as the original one on
// data where many series have the same value, so that functions that sort by value have to order series with equal
// values. Each query runs on both engines, and the results of each engine must not change when matchers propagate.
func TestPropagateMatchersWithEqualValues(t *testing.T) {
	// Go's sort uses insertion sort, which is stable, for 12 or fewer elements, so the data needs more series than that.
	queryable := promqltest.LoadedStorage(t, `
		load 1m
			left{i="00", env="x"} 0
			left{i="01", env="y"} 1
			left{i="02", env="x"} 0
			left{i="03", env="y"} 1
			left{i="04", env="x"} 0
			left{i="05", env="y"} 1
			left{i="06", env="x"} 0
			left{i="07", env="y"} 1
			left{i="08", env="x"} 0
			left{i="09", env="y"} 1
			left{i="10", env="x"} 0
			left{i="11", env="y"} 1
			left{i="12", env="x"} 0
			right{i="00", env="x"} 1
			right{i="01", env="y"} 1
			right{i="02", env="x"} 1
			right{i="03", env="y"} 1
			right{i="04", env="x"} 1
			right{i="05", env="y"} 1
			right{i="06", env="x"} 1
			right{i="07", env="y"} 1
			right{i="08", env="x"} 1
			right{i="09", env="y"} 1
			right{i="10", env="x"} 1
			right{i="11", env="y"} 1
			right{i="12", env="x"} 1
	`)

	opts := streamingpromql.NewTestEngineOpts()
	opts.EnablePropagateMatchers = false
	planner, err := streamingpromql.NewQueryPlanner(opts, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	mimirEngine, err := streamingpromql.NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)
	engines := map[string]promql.QueryEngine{
		"Mimir's engine":     mimirEngine,
		"Prometheus' engine": promql.NewEngine(streamingpromql.NewTestEngineOpts().CommonOpts),
	}

	testCases := map[string]struct {
		query string
		// ordered is true if the order of the results is part of the result, as the query is sorted.
		ordered bool
	}{
		"limitk with sort on the left side": {
			// limitk keeps the first series in the order of its input, and the binary operation returns series in the order of its left side.
			query: `limitk(3, sort(left) * on(i, env) right{env="x"})`,
		},
		"limitk with sort_desc on the left side": {
			query: `limitk(3, sort_desc(left) * on(i, env) right{env="x"})`,
		},
		"limitk with sort on the right side": {
			query: `limitk(3, right{env="x"} * on(i, env) sort(left))`,
		},
		"limitk with sort_by_label on the left side": {
			// sort_by_label compares the full label set when the given labels are equal, so no two series are equal.
			query: `limitk(3, sort_by_label(left, "env") * on(i, env) right{env="x"})`,
		},
		"limitk with sort_by_label_desc on the left side": {
			query: `limitk(3, sort_by_label_desc(left, "env") * on(i, env) right{env="x"})`,
		},
		"limit_ratio with sort on the left side": {
			// limit_ratio selects each series from a hash of its own labels, so the order of its input doesn't matter.
			query: `limit_ratio(0.5, sort(left) * on(i, env) right{env="x"})`,
		},
		"limit_ratio with sort_desc on the left side": {
			query: `limit_ratio(0.5, sort_desc(left) * on(i, env) right{env="x"})`,
		},
		"topk with sort on the left side": {
			query: `topk(3, sort(left) * on(i, env) right{env="x"})`,
		},
		"sort of a binary operation with sort on the left side": {
			query:   `sort(sort(left) * on(i, env) right{env="x"})`,
			ordered: true,
		},
	}

	ctx := user.InjectOrgID(context.Background(), "test")
	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			_, rewrittenExpr := runASTOptimizationPass(t, ctx, testCase.query, func(reg prometheus.Registerer) optimize.ASTOptimizationPass {
				return ast.NewPropagateMatchers(reg)
			})
			rewritten := rewrittenExpr.String()

			for engineName, engine := range engines {
				t.Run(engineName, func(t *testing.T) {
					run := func(query string) []string {
						q, err := engine.NewInstantQuery(ctx, queryable, nil, query, timestamp.Time(0))
						require.NoError(t, err)
						defer q.Close()
						res := q.Exec(ctx)
						require.NoError(t, res.Err)
						vector, err := res.Vector()
						require.NoError(t, err)
						series := make([]string, 0, len(vector))
						for _, sample := range vector {
							series = append(series, sample.Metric.String())
						}
						require.NotEmpty(t, series)
						if !testCase.ordered {
							slices.Sort(series)
						}
						return series
					}
					require.Equal(t, run(testCase.query), run(rewritten), "rewritten query: %s", rewritten)
				})
			}
		})
	}
}
