// SPDX-License-Identifier: AGPL-3.0-only

package integration

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/grafana/dskit/user"
	"github.com/grafana/e2e"
	e2edb "github.com/grafana/e2e/db"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/integration/e2emimir"
	"github.com/grafana/mimir/pkg/frontend/querymiddleware/testdatagen"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sharding/grouppartition"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/promqlext"
	"github.com/grafana/mimir/tools/querytee"
)

const groupPartitioningShards = 4

// TestGroupPartitioning_EndToEndCorrectness checks the group-partitioning inspection results against a
// real Mimir: distributor, ingester, query-scheduler, two queriers and a query-frontend with MQE, query
// sharding and remote execution enabled.
//
// The group-partitioning prototype is not part of the Mimir binary. The test computes each rewrite in
// process and sends it to the query-frontend as public PromQL (see grouppartition.Lower), so it
// exercises the real request path: query-frontend planning and remote execution, the scheduler, the
// queriers, and the ingesters evaluating the partition matchers. For each synthetic query shape it checks:
//
//   - The original query with sharding disabled returns the same number of series as the in-process engine.
//   - Today's hash sharding returns the same result.
//   - The partitioned query returns the same result, with and without hash sharding on top.
//   - Every partition leg and every hash-sharding leg returns the series count measured in process.
func TestGroupPartitioning_EndToEndCorrectness(t *testing.T) {
	s, err := e2e.NewScenario(networkName)
	require.NoError(t, err)
	defer s.Close()

	consul := e2edb.NewConsul()
	require.NoError(t, s.StartAndWaitReady(consul))

	flags := mergeFlags(BlocksStorageFlags(), BlocksStorageS3Flags(), map[string]string{
		// No results cache: the sharded and unsharded requests share tenant, query and time, so a cache
		// could serve one path's response to the other.
		"-query-frontend.cache-results":                       "false",
		"-query-frontend.parallelize-shardable-queries":       "true",
		"-query-frontend.query-sharding-total-shards":         fmt.Sprint(groupPartitioningShards),
		"-query-frontend.enable-remote-execution":             "true",
		"-query-frontend.use-mimir-query-engine-for-sharding": "true",
		"-query-frontend.query-result-response-format":        "protobuf",
		// The synthetic data covers the last 30 minutes and is pushed in a burst of batches: a 2h block range
		// lets the TSDB head accept every batch, and the data stays in the ingester's head.
		"-distributor.ingestion-rate-limit":        "100000000",
		"-distributor.ingestion-burst-size":        "100000000",
		"-blocks-storage.tsdb.block-ranges-period": "2h",
		"-blocks-storage.tsdb.retention-period":    "24h",
	})

	minio := e2edb.NewMinio(9000, flags["-blocks-storage.s3.bucket-name"])
	require.NoError(t, s.StartAndWaitReady(minio))

	queryScheduler := e2emimir.NewQueryScheduler("query-scheduler", flags)
	require.NoError(t, s.StartAndWaitReady(queryScheduler))
	flags["-query-frontend.scheduler-address"] = queryScheduler.NetworkGRPCEndpoint()
	flags["-querier.scheduler-address"] = queryScheduler.NetworkGRPCEndpoint()

	queryFrontend := e2emimir.NewQueryFrontend("query-frontend", consul.NetworkHTTPEndpoint(), flags)
	require.NoError(t, s.Start(queryFrontend))

	ingester := e2emimir.NewIngester("ingester", consul.NetworkHTTPEndpoint(), flags)
	distributor := e2emimir.NewDistributor("distributor", consul.NetworkHTTPEndpoint(), flags)
	querier1 := e2emimir.NewQuerier("querier-1", consul.NetworkHTTPEndpoint(), flags)
	querier2 := e2emimir.NewQuerier("querier-2", consul.NetworkHTTPEndpoint(), flags)
	require.NoError(t, s.StartAndWaitReady(querier1, querier2, ingester, distributor))
	require.NoError(t, s.WaitReady(queryFrontend))

	require.NoError(t, distributor.WaitSumMetrics(e2e.Equals(512+1), "cortex_ring_tokens_total"))
	require.NoError(t, querier1.WaitSumMetrics(e2e.Equals(512), "cortex_ring_tokens_total"))
	require.NoError(t, querier2.WaitSumMetrics(e2e.Equals(512), "cortex_ring_tokens_total"))
	require.NoError(t, queryFrontend.WaitSumMetricsWithOptions(e2e.Equals(2), []string{"cortex_ring_members"}, e2e.WithLabelMatchers(
		labels.MustNewMatcher(labels.MatchEqual, "name", "querier"),
		labels.MustNewMatcher(labels.MatchEqual, "state", "ACTIVE"))))
	require.NoError(t, queryScheduler.WaitSumMetrics(e2e.Equals(8), "cortex_query_scheduler_connected_querier_clients"))

	to := time.Now().Truncate(grouppartition.ScrapeInterval)
	from := to.Add(-30 * time.Minute)
	cases := grouppartition.Cases(from, to)

	// One tenant per case, because some cases share metric names.
	tenant := func(c grouppartition.Case) string { return "gp-" + c.ID }
	for _, c := range cases {
		pushGroupPartitioningSeries(t, distributor, tenant(c), c.All())
	}

	comparator := querytee.NewSamplesComparator(querytee.SampleComparisonOptions{Tolerance: 1e-6, UseRelativeError: true})
	var report []string

	for _, c := range cases {
		t.Run(c.ID, func(t *testing.T) {
			unshardedClient, err := e2emimir.NewClient("", queryFrontend.HTTPEndpoint(), "", "", tenant(c), e2emimir.WithAddHeader("Sharding-Control", "0"))
			require.NoError(t, err)
			unshardedClient.SetTimeout(2 * time.Minute)
			shardedClient, err := e2emimir.NewClient("", queryFrontend.HTTPEndpoint(), "", "", tenant(c))
			require.NoError(t, err)
			shardedClient.SetTimeout(2 * time.Minute)

			query := func(client *e2emimir.Client, q string) []byte {
				t.Helper()
				res, body, err := client.QueryRawAt(q, to)
				return requireSuccessfulQueryResponse(t, res, body, err)
			}
			compare := func(name string, expected, actual []byte) {
				t.Helper()
				_, err := comparator.Compare(normalizeResponseAnnotations(t, expected), normalizeResponseAnnotations(t, actual), to)
				require.NoError(t, err, name)
			}
			countE2E := func(legs []parser.Expr) ([]int, int) {
				t.Helper()
				var per []int
				total := 0
				for _, leg := range legs {
					n := resultSeriesCount(t, query(unshardedClient, leg.String()))
					per = append(per, n)
					total += n
				}
				return per, total
			}

			// In-process reference: the same engine and data as the inspection tests.
			ctx := user.InjectOrgID(t.Context(), tenant(c))
			queryable := testdatagen.StorageSeriesQueryable(c.All())
			eng, err := grouppartition.NewEngine()
			require.NoError(t, err)
			inProcess, inProcessRes, err := grouppartition.Instant(ctx, eng, queryable, c.Query, to)
			require.NoError(t, err)
			defer inProcess.Close()
			params := &planning.QueryParameters{TimeRange: types.NewInstantQueryTimeRange(to), LookbackDelta: streamingpromql.DefaultLookbackDelta, OriginalExpression: c.Query}

			hashExpr, err := grouppartition.HashShardingPass(groupPartitioningShards).Apply(ctx, parseGroupPartitioningQuery(t, c.Query), params)
			require.NoError(t, err)
			expectSharded := len(grouppartition.OutermostConcats(hashExpr)) > 0

			// The query-frontend's sharding rewrites counter must not move for an unsharded request, and must
			// increase for a sharded request of a shardable query, so that neither path passes by accident.
			const rewritesMetric = "cortex_frontend_query_sharding_rewrites_succeeded_total"
			rewrites := func() float64 {
				v, err := queryFrontend.SumMetrics([]string{rewritesMetric})
				require.NoError(t, err)
				return v[0]
			}
			before := rewrites()
			original := query(unshardedClient, c.Query)
			require.NoError(t, queryFrontend.WaitSumMetrics(e2e.Equals(before), rewritesMetric))
			require.Equal(t, grouppartition.SeriesCount(inProcessRes), resultSeriesCount(t, original), "unsharded query-frontend result size vs in-process engine")
			before = rewrites()
			compare("today's hash sharding vs unsharded", original, query(shardedClient, c.Query))
			if expectSharded {
				require.NoError(t, queryFrontend.WaitSumMetrics(e2e.Greater(before), rewritesMetric))
			}
			line := fmt.Sprintf("%-4s result=%-5d hash-sharded==unsharded (sharded=%v)", c.ID, resultSeriesCount(t, original), expectSharded)

			// Today's hash-sharding legs, sent with their __query_shard__ matchers.
			hashTotal := 0
			for _, concat := range grouppartition.OutermostConcats(hashExpr) {
				wantPer, want, err := grouppartition.CountLegs(ctx, eng, queryable, concat.Legs, to)
				require.NoError(t, err)
				gotPer, got := countE2E(concat.Legs)
				require.Equal(t, wantPer, gotPer, "series per hash-sharding leg: in process vs end to end")
				hashTotal += want
				require.Equal(t, want, got)
			}
			if hashTotal > 0 {
				line += fmt.Sprintf(" today-to-frontend=%-5d", hashTotal)
			}

			pass := grouppartition.NewPass(grouppartition.Snapshot{Series: c.Known}, groupPartitioningShards, nil)
			if !pass.Applicable(parseGroupPartitioningQuery(t, c.Query)) {
				report = append(report, line+" partitioning=not-applicable")
				return
			}
			rewritten, err := pass.Apply(ctx, parseGroupPartitioningQuery(t, c.Query), params)
			require.NoError(t, err)

			partTotal := 0
			catchAllSeries := 0
			for _, concat := range grouppartition.OutermostConcats(rewritten) {
				wantPer, want, err := grouppartition.CountLegs(ctx, eng, queryable, concat.Legs, to)
				require.NoError(t, err)
				gotPer, got := countE2E(concat.Legs)
				require.Equal(t, wantPer, gotPer, "series per partition leg: in process vs end to end")
				partTotal += want
				catchAllSeries += want - sumInts(wantPer[:len(wantPer)-1])
				require.Equal(t, want, got)
			}

			// Negative control: without the catch-all leg, the series created after the metadata snapshot are
			// lost, so the comparison must fail. This shows the comparison detects a wrong rewrite.
			if catchAllSeries > 0 {
				broken, err := pass.Apply(ctx, parseGroupPartitioningQuery(t, c.Query), params)
				require.NoError(t, err)
				parser.Inspect(broken, func(n parser.Node, _ []parser.Node) error {
					if call, ok := n.(*parser.Call); ok && call.Func.Name == "__sharded_concat__" {
						call.Args = call.Args[:len(call.Args)-1]
					}
					return nil
				})
				brokenResp := query(unshardedClient, grouppartition.Lower(broken).String())
				_, err = comparator.Compare(normalizeResponseAnnotations(t, original), normalizeResponseAnnotations(t, brokenResp), to)
				require.Error(t, err, "dropping the catch-all leg must change the result")
				line += " negative-control=detected"
			}

			lowered := grouppartition.Lower(rewritten).String()
			compare("partitioned vs unsharded", original, query(unshardedClient, lowered))
			compare("partitioned with hash sharding on top vs unsharded", original, query(shardedClient, lowered))
			report = append(report, line+fmt.Sprintf(" partitioned-to-frontend=%-5d partitioned==unsharded (with and without hash sharding)", partTotal))
		})
	}

	t.Logf("end-to-end results:\n%s", strings.Join(report, "\n"))
}

func pushGroupPartitioningSeries(t *testing.T, distributor *e2emimir.MimirService, tenant string, series []storage.Series) {
	t.Helper()
	client, err := e2emimir.NewClient(distributor.HTTPEndpoint(), "", "", "", tenant)
	require.NoError(t, err)
	client.SetTimeout(time.Minute)

	const batchSize = 1000
	var batch []prompb.TimeSeries
	flush := func() {
		if len(batch) == 0 {
			return
		}
		res, err := client.Push(batch)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, res.StatusCode, "tenant %s", tenant)
		batch = batch[:0]
	}
	for _, s := range series {
		ts := prompb.TimeSeries{}
		s.Labels().Range(func(l labels.Label) { ts.Labels = append(ts.Labels, prompb.Label{Name: l.Name, Value: l.Value}) })
		it := s.Iterator(nil)
		for vt := it.Next(); vt != chunkenc.ValNone; vt = it.Next() {
			switch vt {
			case chunkenc.ValFloat:
				sampleTime, v := it.At()
				ts.Samples = append(ts.Samples, prompb.Sample{Timestamp: sampleTime, Value: v})
			case chunkenc.ValFloatHistogram:
				sampleTime, fh := it.AtFloatHistogram(nil)
				ts.Histograms = append(ts.Histograms, prompb.FromFloatHistogram(sampleTime, fh))
			case chunkenc.ValHistogram:
				sampleTime, h := it.AtHistogram(nil)
				ts.Histograms = append(ts.Histograms, prompb.FromIntHistogram(sampleTime, h))
			}
		}
		require.NoError(t, it.Err())
		batch = append(batch, ts)
		if len(batch) == batchSize {
			flush()
		}
	}
	flush()
}

func sumInts(values []int) int {
	total := 0
	for _, v := range values {
		total += v
	}
	return total
}

func parseGroupPartitioningQuery(t *testing.T, q string) parser.Expr {
	t.Helper()
	expr, err := promqlext.NewPromQLParser().ParseExpr(q)
	require.NoError(t, err)
	return expr
}

// normalizeResponseAnnotations removes expression positions from a query response's annotations, because
// a rewritten query reports the same annotation at a different position.
func normalizeResponseAnnotations(t *testing.T, body []byte) []byte {
	t.Helper()
	var resp map[string]any
	require.NoError(t, json.Unmarshal(body, &resp))
	for _, key := range []string{"warnings", "infos"} {
		raw, ok := resp[key].([]any)
		if !ok {
			continue
		}
		var annotations []string
		for _, a := range raw {
			annotations = append(annotations, fmt.Sprint(a))
		}
		resp[key] = grouppartition.NormalizeAnnotations(annotations)
	}
	out, err := json.Marshal(resp)
	require.NoError(t, err)
	return out
}

func resultSeriesCount(t *testing.T, body []byte) int {
	t.Helper()
	var resp struct {
		Data struct {
			ResultType string            `json:"resultType"`
			Result     []json.RawMessage `json:"result"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(body, &resp), string(body))
	return len(resp.Data.Result)
}
