// SPDX-License-Identifier: AGPL-3.0-only

package streamingpromql

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/querier/stats"
)

func BenchmarkInfoFunction_FilterPushdown(b *testing.B) {
	// Build a realistic storage fixture with 300 targets and 10 inner series per target
	// (3,000 inner series total):
	// - cluster="cluster-0" matches 2/300 targets (high selectivity, benefits from pushdown).
	// - cluster="nonexistent" matches 0/300 targets (short-circuits inner select).
	// - env="prod" matches all 300 targets (> 255 cap, exercises overflow fallback).
	const (
		numTargets      = 300
		seriesPerTarget = 10
	)

	var sb strings.Builder
	sb.WriteString("load 1m\n")
	for tIdx := range numTargets {
		job := fmt.Sprintf("job-%03d", tIdx/10)
		inst := fmt.Sprintf("inst-%03d", tIdx)
		cluster := fmt.Sprintf("cluster-%03d", tIdx/2)
		fmt.Fprintf(&sb, "\ttarget_info{job=%q, instance=%q, cluster=%q, env=\"prod\"} 1x10\n", job, inst, cluster)
		for sIdx := range seriesPerTarget {
			fmt.Fprintf(&sb, "\thttp_requests_total{job=%q, instance=%q, path=\"/p%d\"} 0+1x10\n", job, inst, sIdx)
		}
	}

	st := promqltest.LoadedStorage(b, sb.String())
	b.Cleanup(func() { require.NoError(b, st.Close()) })

	opts := NewTestEngineOpts()
	opts.Pedantic = false
	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(b, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(b, err)

	start := timestamp.Time(5 * 60 * 1000)
	end := timestamp.Time(10 * 60 * 1000)
	step := time.Minute

	cases := []struct {
		name   string
		expr   string
		rangeQ bool
	}{
		{
			name:   "selective_vector",
			expr:   `info(http_requests_total, {cluster="cluster-000"})`,
			rangeQ: false,
		},
		{
			name:   "selective_rate",
			expr:   `info(rate(http_requests_total[5m]), {cluster="cluster-000"})`,
			rangeQ: true,
		},
		{
			name:   "empty_filter",
			expr:   `info(http_requests_total, {cluster="nonexistent"})`,
			rangeQ: false,
		},
		{
			name:   "overflow_fallback",
			expr:   `info(http_requests_total, {env="prod"})`,
			rangeQ: false,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			ctx := b.Context()
			for b.Loop() {
				if tc.rangeQ {
					rq, qErr := engine.NewRangeQuery(ctx, st, nil, tc.expr, start, end, step)
					require.NoError(b, qErr)
					res := rq.Exec(ctx)
					require.NoError(b, res.Err)
					rq.Close()
				} else {
					iq, qErr := engine.NewInstantQuery(ctx, st, nil, tc.expr, end)
					require.NoError(b, qErr)
					res := iq.Exec(ctx)
					require.NoError(b, res.Err)
					iq.Close()
				}
			}
		})
	}
}
