// SPDX-License-Identifier: AGPL-3.0-only

package querier

import (
	"fmt"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/util"
	"github.com/grafana/mimir/pkg/util/test/cardinalityfixture"
)

// TestLabelValuesCardinalityLimit_Memory measures the querier's sort and cut of a merged __name__ response to the
// top limit values, and the JSON encoding of the answer. It is a measurement, run on demand: set
// CARDINALITY_MERGE_MEASURE=1, and the tenant shape as JSON in CARDINALITY_FIXTURE (see cardinalityfixture.Config).
func TestLabelValuesCardinalityLimit_Memory(t *testing.T) {
	if os.Getenv("CARDINALITY_MERGE_MEASURE") == "" {
		t.Skip("measurement; set CARDINALITY_MERGE_MEASURE=1 to run")
	}
	cfg, err := cardinalityfixture.ConfigFromEnv("CARDINALITY_FIXTURE")
	require.NoError(t, err)
	// Only the per-name totals matter here, so one partition is enough.
	cfg.Partitions = 1
	tenant, err := cardinalityfixture.Generate(cfg)
	require.NoError(t, err)

	for _, limit := range []int{500, 20_000, 100_000} {
		t.Run(fmt.Sprintf("limit=%d", limit), func(t *testing.T) {
			// The merged response as the distributor returns it.
			values := make(map[string]uint64, cfg.Names)
			for i, s := range tenant.Series {
				values[tenant.Name(uint32(i))] = uint64(s)
			}
			resp := &client.LabelValuesCardinalityResponse{Items: []*client.LabelValueSeriesCount{{LabelName: model.MetricNameLabel, LabelValueSeries: values}}}
			base := cardinalityfixture.LiveHeap()

			sampler := cardinalityfixture.StartHeapSampler(time.Millisecond)
			cutStart := time.Now()
			out := toLabelValuesCardinalityResponse(tenant.TotalSeries(), resp, limit)
			cutTime := time.Since(cutStart)
			cutPeak := sampler.Stop()

			sampler = cardinalityfixture.StartHeapSampler(time.Millisecond)
			rec := httptest.NewRecorder()
			encStart := time.Now()
			util.WriteJSONResponse(rec, out)
			encTime := time.Since(encStart)
			encPeak := sampler.Stop()

			require.Len(t, out.Labels, 1)
			require.Len(t, out.Labels[0].Cardinality, limit)
			for i, c := range out.Labels[0].Cardinality {
				require.Equal(t, uint64(tenant.Series[i]), c.SeriesCount)
			}

			mib := func(v uint64) string { return fmt.Sprintf("%.1f MiB", float64(v-min(v, base))/(1<<20)) }
			t.Logf("limit=%d names=%d cut=%s cut_peak_over_merged=%s encode=%s encode_peak_over_merged=%s json_bytes=%d",
				limit, cfg.Names, cutTime, mib(cutPeak), encTime, mib(encPeak), rec.Body.Len())
		})
	}
}
