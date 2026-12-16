// SPDX-License-Identifier: AGPL-3.0-only

// Package cardinalityfixture generates a synthetic tenant for cardinality tests: metric names with a chosen
// series-count distribution, and each series placed in one of a number of partitions at random, as by series hash.
package cardinalityfixture

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"sort"
	"strings"
)

// Anchor fixes the series count of the name at a rank (1-based). Counts between anchors are interpolated in log-log
// space; ranks after the last anchor take the last anchor's count.
type Anchor struct {
	Rank   int     `json:"rank"`
	Series float64 `json:"series"`
}

// Config is the shape of the generated tenant.
type Config struct {
	Names      int      `json:"names"`
	Partitions int      `json:"partitions"`
	Anchors    []Anchor `json:"anchors"`
	// TotalSeries scales every count so the tenant's series sum to about this value; every name keeps at least one
	// series. Zero keeps the anchors' counts.
	TotalSeries int    `json:"total_series"`
	MeanNameLen int    `json:"mean_name_len"`
	Seed        uint64 `json:"seed"`
}

// DefaultConfig is a generic shape small enough for a unit test.
func DefaultConfig() Config {
	return Config{
		Names:       1_000_000,
		Partitions:  64,
		Anchors:     []Anchor{{1, 1_000_000}, {100, 50_000}, {10_000, 500}, {100_000, 10}, {500_000, 1}},
		MeanNameLen: 64,
		Seed:        1,
	}
}

// ConfigFromEnv reads a Config as JSON from the environment variable, or returns DefaultConfig if it is not set.
func ConfigFromEnv(name string) (Config, error) {
	v := os.Getenv(name)
	if v == "" {
		return DefaultConfig(), nil
	}
	cfg := DefaultConfig()
	if err := json.Unmarshal([]byte(v), &cfg); err != nil {
		return Config{}, fmt.Errorf("parsing %s: %w", name, err)
	}
	return cfg, nil
}

// Count is the number of series of one name in one partition.
type Count struct {
	Name   uint32
	Series uint32
}

// Tenant is a generated tenant.
type Tenant struct {
	Config Config
	// Series is the total series count of each name, by rank (index 0 is rank 1).
	Series []uint32
	// ByPartition holds, for each partition, the names it has with their series counts, in rank order.
	ByPartition [][]Count
}

// Generate builds a tenant from the config.
func Generate(cfg Config) (*Tenant, error) {
	if cfg.Names <= 0 || cfg.Partitions <= 0 || len(cfg.Anchors) == 0 {
		return nil, fmt.Errorf("names, partitions and anchors are required")
	}
	anchors := append([]Anchor(nil), cfg.Anchors...)
	sort.Slice(anchors, func(i, j int) bool { return anchors[i].Rank < anchors[j].Rank })

	raw := make([]float64, cfg.Names)
	for i := range raw {
		raw[i] = interpolate(anchors, i+1)
	}
	scale := 1.0
	if cfg.TotalSeries > 0 {
		scale = solveScale(raw, float64(cfg.TotalSeries))
	}
	t := &Tenant{Config: cfg, Series: make([]uint32, cfg.Names), ByPartition: make([][]Count, cfg.Partitions)}
	for i, c := range raw {
		t.Series[i] = uint32(max(1, math.Round(c*scale)))
	}

	r := rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15))
	perPartition := make([]uint32, cfg.Partitions)
	touched := make([]int, 0, cfg.Partitions)
	for name, s := range t.Series {
		touched = touched[:0]
		for range s {
			p := r.IntN(cfg.Partitions)
			if perPartition[p] == 0 {
				touched = append(touched, p)
			}
			perPartition[p]++
		}
		for _, p := range touched {
			t.ByPartition[p] = append(t.ByPartition[p], Count{Name: uint32(name), Series: perPartition[p]})
			perPartition[p] = 0
		}
	}
	return t, nil
}

func interpolate(anchors []Anchor, rank int) float64 {
	if rank <= anchors[0].Rank {
		return anchors[0].Series
	}
	for i := 1; i < len(anchors); i++ {
		a, b := anchors[i-1], anchors[i]
		if rank <= b.Rank {
			x := (math.Log(float64(rank)) - math.Log(float64(a.Rank))) / (math.Log(float64(b.Rank)) - math.Log(float64(a.Rank)))
			return math.Exp(math.Log(a.Series) + x*(math.Log(b.Series)-math.Log(a.Series)))
		}
	}
	return anchors[len(anchors)-1].Series
}

// solveScale finds f such that the sum of max(1, round(c*f)) is about total.
func solveScale(raw []float64, total float64) float64 {
	sum := func(f float64) float64 {
		var s float64
		for _, c := range raw {
			s += max(1, math.Round(c*f))
		}
		return s
	}
	lo, hi := 0.0, 1.0
	for sum(hi) < total {
		hi *= 2
	}
	for range 50 {
		mid := (lo + hi) / 2
		if sum(mid) < total {
			lo = mid
		} else {
			hi = mid
		}
	}
	return hi
}

const filler = "abcdefghijklmnopqrstuvwxyz_abcdefghijklmnopqrstuvwxyz_abcdefghijklmnopqrstuvwxyz_abcdefghijklmnopqrstuvwxyz_abcdefghijklmnopqrstuvwxyz_abcdefghijklmnopqrstuvwxyz_abcdefghijklmnopqrstuvwxyz_abcdefghijklmnopqrstuvwxyz_"

// Name returns the metric name of the name at index i. Names are distinct, valid metric names, their sort order is
// unrelated to rank, and their mean length is about MeanNameLen.
func (t *Tenant) Name(i uint32) string {
	prefix := fmt.Sprintf("m%09d_", nameKey(i))
	mean := max(t.Config.MeanNameLen, len(prefix)+1)
	spread := min(mean-len(prefix)-1, mean/3)
	n := mean
	if spread > 0 {
		n = mean - spread + int(mix(i)%uint64(2*spread+1))
	}
	var b strings.Builder
	b.Grow(n)
	b.WriteString(prefix)
	for b.Len() < n {
		b.WriteString(filler[:min(len(filler), n-b.Len())])
	}
	return b.String()
}

// nameKey orders names: names sort as their keys do, because the key is the fixed-width start of the name.
// i*a mod 1e9 is a bijection on [0, 1e9) because a is coprime with 1e9.
func nameKey(i uint32) uint64 { return (uint64(i) * 387_420_489) % 1_000_000_000 }

// NameKey returns a key that orders names as the names themselves sort.
func (t *Tenant) NameKey(i uint32) uint64 { return nameKey(i) }

// SortPartitionsByName sorts each partition's counts by name, as an ingester lists label values.
func (t *Tenant) SortPartitionsByName() {
	for _, p := range t.ByPartition {
		sort.Slice(p, func(a, b int) bool { return nameKey(p[a].Name) < nameKey(p[b].Name) })
	}
}

// TotalSeries returns the tenant's series count.
func (t *Tenant) TotalSeries() uint64 {
	var s uint64
	for _, c := range t.Series {
		s += uint64(c)
	}
	return s
}

// Pairs returns the number of (name, partition) pairs.
func (t *Tenant) Pairs() int {
	n := 0
	for _, p := range t.ByPartition {
		n += len(p)
	}
	return n
}

func mix(x uint32) uint64 {
	z := uint64(x) + 0x9e3779b97f4a7c15
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}
