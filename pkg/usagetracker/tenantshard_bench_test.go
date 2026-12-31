// SPDX-License-Identifier: AGPL-3.0-only

package usagetracker

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/grafana/mimir/pkg/usagetracker/clock"
	"github.com/grafana/mimir/pkg/usagetracker/tenantshard"
)

func BenchmarkTenantShard(b *testing.B) {
	for _, version := range []int{2} {
		b.Run(fmt.Sprintf("impl=v%d", version), func(b *testing.B) {
			newShard, err := tenantshard.NewFactory(version, tenantshard.DefaultNumShards)
			require.NoError(b, err)

			for _, totalSeries := range []int{1e6, 10e6, 100e6} {
				b.Run(fmt.Sprintf("totalSeries=%d", totalSeries), func(b *testing.B) {
					series := make([]uint64, totalSeries)
					for i := range series {
						series[i] = rand.Uint64() << 7
					}

					m := newShard.New(uint32(len(series)))
					benchmarkWithSeries(b, m, series)
				})
			}
		})
	}
}

type tenantShardMap interface {
	Put(key uint64, value clock.Minutes, series, limit *atomic.Uint64, track bool) (created, rejected bool)
	PutBatch(keys []uint64, value clock.Minutes, series, limit *atomic.Uint64, track bool, created, rejected []uint64) ([]uint64, []uint64)
}

func benchmarkWithSeries[T tenantShardMap](b *testing.B, m T, keys []uint64) {
	series := atomic.NewUint64(0)
	limit := atomic.NewUint64(uint64(2 * len(keys)))
	minutes := clock.Minutes(0)
	for _, s := range keys {
		_, _ = m.Put(s, minutes, series, limit, true)
		if s%32 == 0 {
			minutes++
			if minutes >= 120 {
				minutes = 0
			}
		}
	}

	b.Run("method=Put", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			for _, s := range keys {
				_, _ = m.Put(s, minutes, series, limit, true)
				if s%32 == 0 {
					minutes++
					if minutes >= 120 {
						minutes = 0
					}
				}
			}
		}
	})

	b.Run("method=PutBatch", func(b *testing.B) {
		const batch = 64
		var created, rejected []uint64
		for i := 0; i < b.N; i++ {
			for off := 0; off < len(keys); off += batch {
				end := min(off+batch, len(keys))
				created, rejected = m.PutBatch(keys[off:end], minutes, series, limit, true, created[:0], rejected[:0])
				minutes = (minutes + 1) % 120
			}
		}
	})

	b.Run("method=Put/sameMinute", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			for _, s := range keys {
				_, _ = m.Put(s, minutes, series, limit, true)
			}
		}
	})

	b.Run("method=PutBatch/sameMinute", func(b *testing.B) {
		var created, rejected []uint64
		for i := 0; i < b.N; i++ {
			created, rejected = m.PutBatch(keys, minutes, series, limit, true, created[:0], rejected[:0])
		}
	})
}
