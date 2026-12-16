// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/grafana/dskit/user"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/util/test/cardinalityfixture"
)

// sizeCountingLabelValuesCardinalityServer marshals each message, as gRPC does, and counts the bytes and values sent.
type sizeCountingLabelValuesCardinalityServer struct {
	client.Ingester_LabelValuesCardinalityServer
	ctx      context.Context
	bytes    int
	values   int
	messages int
	counts   map[string]uint64
	// last is the last sorted value received for each label name, to check the order.
	last map[string]string
	err  error
}

func (s *sizeCountingLabelValuesCardinalityServer) Send(resp *client.LabelValuesCardinalityResponse) error {
	data, err := resp.Marshal()
	if err != nil {
		return err
	}
	s.bytes += len(data)
	s.messages++
	for _, item := range resp.Items {
		s.values += len(item.LabelValueSeries) + len(item.SortedValues)
		if s.counts != nil {
			for v, c := range item.LabelValueSeries {
				s.counts[v] += c
			}
			for i, v := range item.SortedValues {
				s.counts[v] += item.SortedCounts[i]
			}
		}
		if s.last != nil && len(item.SortedValues) > 0 {
			if len(item.SortedValues) != len(item.SortedCounts) {
				s.err = fmt.Errorf("%d values but %d counts", len(item.SortedValues), len(item.SortedCounts))
			}
			prev, seen := s.last[item.LabelName]
			for _, v := range item.SortedValues {
				if seen && v <= prev && s.err == nil {
					s.err = fmt.Errorf("value %q after %q", v, prev)
				}
				prev, seen = v, true
			}
			s.last[item.LabelName] = prev
		}
	}
	return nil
}

func (s *sizeCountingLabelValuesCardinalityServer) Context() context.Context { return s.ctx }

// pushFixturePartition pushes the series one partition of the generated tenant holds, with a sample at now.
func pushFixturePartition(b testing.TB, i *Ingester, ctx context.Context, tenant *cardinalityfixture.Tenant, partition int) (series int) {
	return pushFixturePartitionWithPrefix(b, i, ctx, tenant, partition, "", 1, 0)
}

// pushFixturePartitionWithPrefix pushes factor times the series of each name in the partition, with instance labels
// starting with prefix, and one series under each of extraNames names that the tenant does not have.
func pushFixturePartitionWithPrefix(b testing.TB, i *Ingester, ctx context.Context, tenant *cardinalityfixture.Tenant, partition int, prefix string, factor, extraNames int) (series int) {
	const batch = 10_000
	now := time.Now().UnixMilli()
	req := &mimirpb.WriteRequest{Source: mimirpb.API}
	flush := func() {
		if len(req.Timeseries) == 0 {
			return
		}
		_, err := i.Push(ctx, req)
		require.NoError(b, err)
		req = &mimirpb.WriteRequest{Source: mimirpb.API}
	}
	add := func(name string, job uint32, instance string) {
		req.Timeseries = append(req.Timeseries, mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{
			Labels: mimirpb.FromLabelsToLabelAdapters(labels.FromStrings(
				model.MetricNameLabel, name,
				"job", "job-"+strconv.Itoa(int(job%16)),
				"instance", instance,
			)),
			// A new slice per series: Push returns series to a pool that reuses their slices.
			Samples: []mimirpb.Sample{{TimestampMs: now, Value: 1}},
		}})
		series++
		if len(req.Timeseries) >= batch {
			flush()
		}
	}
	for _, c := range tenant.ByPartition[partition] {
		name := tenant.Name(c.Name)
		for s := range int(c.Series) * factor {
			add(name, c.Name, prefix+strconv.Itoa(s))
		}
	}
	for n := range extraNames {
		id := uint32(tenant.Config.Names + n)
		add(tenant.Name(id), id, prefix+"0")
	}
	flush()
	return series
}

func cpuTime() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// BenchmarkIngester_LabelValuesCardinality_MetricNames measures LabelValuesCardinality for __name__ on one
// ingester's head, built from one partition of a generated tenant. The tenant shape comes as JSON from
// CARDINALITY_FIXTURE (see cardinalityfixture.Config); without it a small generic shape is used.
// CARDINALITY_CHURN=f adds f inactive series for each active one, and f inactive names per active name, all
// older than the active series idle timeout.
func BenchmarkIngester_LabelValuesCardinality_MetricNames(b *testing.B) {
	const userID = "test"
	cfg, err := cardinalityfixture.ConfigFromEnv("CARDINALITY_FIXTURE")
	require.NoError(b, err)
	tenant, err := cardinalityfixture.Generate(cfg)
	require.NoError(b, err)

	churn := 0
	if v := os.Getenv("CARDINALITY_CHURN"); v != "" {
		churn, err = strconv.Atoi(v)
		require.NoError(b, err)
	}

	i := prepareHealthyIngester(b, nil)
	ctx := user.InjectOrgID(context.Background(), userID)
	names := len(tenant.ByPartition[0])
	inactive := 0
	if churn > 0 {
		inactive = pushFixturePartitionWithPrefix(b, i, ctx, tenant, 0, "churned-", churn, churn*names)
		// Age every series pushed so far out of the active series tracker.
		i.updateActiveSeries(time.Now().Add(i.cfg.ActiveSeriesMetrics.IdleTimeout + time.Minute))
	}
	series := pushFixturePartition(b, i, ctx, tenant, 0)

	for method, want := range map[client.CountMethod]int{client.IN_MEMORY: series + inactive, client.ACTIVE: series} {
		stats, err := i.UserStats(ctx, &client.UserStatsRequest{CountMethod: method})
		require.NoError(b, err)
		require.Equal(b, uint64(want), stats.NumSeries, "head series for %s", method)
	}

	for _, bc := range []struct {
		method client.CountMethod
		sorted bool
	}{{client.IN_MEMORY, false}, {client.ACTIVE, false}, {client.ACTIVE, true}} {
		method := bc.method
		if churn > 0 && method == client.IN_MEMORY {
			continue // The in-memory answer includes the churned series, so it does not match the fixture.
		}
		b.Run(fmt.Sprintf("names=%d/series=%d/inactive=%d/method=%s/sorted=%t", names, series, inactive, method, bc.sorted), func(b *testing.B) {
			req := &client.LabelValuesCardinalityRequest{LabelNames: []string{model.MetricNameLabel}, CountMethod: method, Sorted: bc.sorted}

			// Check the answer once against the fixture.
			check := &sizeCountingLabelValuesCardinalityServer{ctx: ctx, counts: map[string]uint64{}, last: map[string]string{}}
			require.NoError(b, i.LabelValuesCardinality(req, check))
			require.NoError(b, check.err)
			require.Len(b, check.counts, names)
			for _, c := range tenant.ByPartition[0] {
				require.Equal(b, uint64(c.Series), check.counts[tenant.Name(c.Name)])
			}

			b.ReportAllocs()
			b.ResetTimer()
			cpuStart := cpuTime()
			var srv *sizeCountingLabelValuesCardinalityServer
			for n := 0; n < b.N; n++ {
				srv = &sizeCountingLabelValuesCardinalityServer{ctx: ctx}
				require.NoError(b, i.LabelValuesCardinality(req, srv))
			}
			cpu := cpuTime() - cpuStart
			b.StopTimer()
			b.ReportMetric(cpu.Seconds()/float64(b.N), "cpu-s/op")
			b.ReportMetric(float64(srv.bytes), "bytes-sent/op")
			b.ReportMetric(float64(srv.messages), "messages/op")
			workers := i.cfg.ComputeWorkers
			if workers == 0 {
				workers = runtime.GOMAXPROCS(0)
			}
			b.ReportMetric(float64(workers), "compute-workers")
		})
	}
}

func TestIngester_LabelValuesCardinality_Sorted(t *testing.T) {
	const userID = "test"
	cfg := cardinalityfixture.DefaultConfig()
	cfg.Names, cfg.Partitions = 5_000, 4
	cfg.Anchors = []cardinalityfixture.Anchor{{Rank: 1, Series: 2_000}, {Rank: 100, Series: 20}, {Rank: 2_000, Series: 1}}
	tenant, err := cardinalityfixture.Generate(cfg)
	require.NoError(t, err)

	i := prepareHealthyIngester(t, nil)
	ctx := user.InjectOrgID(context.Background(), userID)
	pushFixturePartition(t, i, ctx, tenant, 0)

	for _, method := range []client.CountMethod{client.IN_MEMORY, client.ACTIVE} {
		t.Run(method.String(), func(t *testing.T) {
			labelNames := []string{model.MetricNameLabel, "job"}
			want := &sizeCountingLabelValuesCardinalityServer{ctx: ctx, counts: map[string]uint64{}}
			require.NoError(t, i.LabelValuesCardinality(&client.LabelValuesCardinalityRequest{LabelNames: labelNames, CountMethod: method}, want))

			got := &sizeCountingLabelValuesCardinalityServer{ctx: ctx, counts: map[string]uint64{}, last: map[string]string{}}
			require.NoError(t, i.LabelValuesCardinality(&client.LabelValuesCardinalityRequest{LabelNames: labelNames, CountMethod: method, Sorted: true}, got))
			require.NoError(t, got.err)
			require.Equal(t, want.counts, got.counts)
			require.Greater(t, got.messages, 1, "the answer must be split into several messages")
		})
	}
}
