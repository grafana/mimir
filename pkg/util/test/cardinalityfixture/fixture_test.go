// SPDX-License-Identifier: AGPL-3.0-only

package cardinalityfixture

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGenerate(t *testing.T) {
	cfg := Config{
		Names:       10_000,
		Partitions:  16,
		Anchors:     []Anchor{{1, 10_000}, {100, 100}, {5_000, 1}},
		TotalSeries: 50_000,
		MeanNameLen: 40,
		Seed:        7,
	}
	tenant, err := Generate(cfg)
	require.NoError(t, err)

	require.InDelta(t, 50_000, float64(tenant.TotalSeries()), 500)
	for i := 1; i < len(tenant.Series); i++ {
		require.LessOrEqual(t, tenant.Series[i], tenant.Series[i-1], "counts must not grow with rank")
	}
	require.Equal(t, uint32(1), tenant.Series[len(tenant.Series)-1])

	// Every series is in exactly one partition.
	perName := make([]uint32, cfg.Names)
	for _, p := range tenant.ByPartition {
		for _, c := range p {
			perName[c.Name] += c.Series
		}
	}
	require.Equal(t, tenant.Series, perName)

	names := map[string]struct{}{}
	totalLen := 0
	for i := range cfg.Names {
		n := tenant.Name(uint32(i))
		names[n] = struct{}{}
		totalLen += len(n)
	}
	require.Len(t, names, cfg.Names)
	require.InDelta(t, 40, float64(totalLen)/float64(cfg.Names), 2)

	tenant.SortPartitionsByName()
	for _, p := range tenant.ByPartition {
		for i := 1; i < len(p); i++ {
			require.Less(t, tenant.Name(p[i-1].Name), tenant.Name(p[i].Name))
		}
	}

	again, err := Generate(cfg)
	again.SortPartitionsByName()
	require.NoError(t, err)
	require.Equal(t, tenant.ByPartition, again.ByPartition, "same seed, same tenant")
}
