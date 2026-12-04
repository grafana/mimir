// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"context"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/ingester/client"
)

// topNAsItems turns a top N answer kept in full (limit 0) into the items the map-based merge returns, without
// label names that have no values.
func topNAsItems(res []LabelValuesTopN) []*client.LabelValueSeriesCount {
	var items []*client.LabelValueSeriesCount
	for _, r := range res {
		if len(r.Top) == 0 {
			continue
		}
		values := make(map[string]uint64, len(r.Top))
		for _, v := range r.Top {
			values[v.Value] = v.SeriesCount
		}
		items = append(items, &client.LabelValueSeriesCount{LabelName: r.LabelName, LabelValueSeries: values})
	}
	return items
}

type sliceStream struct {
	msgs []*client.LabelValuesCardinalityResponse
}

func (s *sliceStream) Recv() (*client.LabelValuesCardinalityResponse, error) {
	if len(s.msgs) == 0 {
		return nil, io.EOF
	}
	m := s.msgs[0]
	s.msgs = s.msgs[1:]
	return m, nil
}

// ingesterAnswer is what one ingester counted, by label name and value.
type ingesterAnswer struct {
	set    int
	zone   string
	counts map[string]map[string]uint64
}

// sortedMessages splits an answer into sorted messages of at most perMsg values, label names in the given order.
func sortedMessages(a ingesterAnswer, labelNames []string, perMsg int) []*client.LabelValuesCardinalityResponse {
	var msgs []*client.LabelValuesCardinalityResponse
	cur := &client.LabelValuesCardinalityResponse{}
	n := 0
	for _, name := range labelNames {
		values := slices.Sorted(maps.Keys(a.counts[name]))
		var item *client.LabelValueSeriesCount
		for _, v := range values {
			if item == nil {
				item = &client.LabelValueSeriesCount{LabelName: name}
				cur.Items = append(cur.Items, item)
			}
			item.SortedValues = append(item.SortedValues, v)
			item.SortedCounts = append(item.SortedCounts, a.counts[name][v])
			if n++; n == perMsg {
				msgs = append(msgs, cur)
				cur, n, item = &client.LabelValuesCardinalityResponse{}, 0, nil
			}
		}
	}
	if len(cur.Items) > 0 {
		msgs = append(msgs, cur)
	}
	return msgs
}

// mapMerge runs today's merge on the answers.
func mapMerge(answers []ingesterAnswer, sets int, approx func(map[string]uint64) uint64) map[string]map[string]uint64 {
	cm := newLabelValuesCardinalityConcurrentMap(sets)
	for _, a := range answers {
		msg := &client.LabelValuesCardinalityResponse{}
		for name, values := range a.counts {
			msg.Items = append(msg.Items, &client.LabelValueSeriesCount{LabelName: name, LabelValueSeries: maps.Clone(values)})
		}
		cm.processMessage(a.set, a.zone, msg)
	}
	out := map[string]map[string]uint64{}
	for _, item := range cm.toResponse(approx).Items {
		out[item.LabelName] = item.LabelValueSeries
	}
	return out
}

func randomCounts(r *rand.Rand, values int, keep float64) map[string]uint64 {
	m := map[string]uint64{}
	for v := range values {
		if r.Float64() < keep {
			m[fmt.Sprintf("value_%04d", v)] = uint64(1 + r.IntN(50))
		}
	}
	return m
}

// TestMergeSortedLabelValuesCardinality_MatchesMapMerge checks that the sorted merge gives the same counts as
// today's merge for the zone and replication layouts the distributor sees.
func TestMergeSortedLabelValuesCardinality_MatchesMapMerge(t *testing.T) {
	labelNames := []string{"__name__", "job"}
	r := rand.New(rand.NewPCG(1, 2))

	// Each case builds the ingesters' answers.
	type layout struct {
		sets   int
		approx func(map[string]uint64) uint64
		build  func() []ingesterAnswer
	}
	answer := func(set int, zone string, keep float64) ingesterAnswer {
		return ingesterAnswer{set: set, zone: zone, counts: map[string]map[string]uint64{
			"__name__": randomCounts(r, 300, keep),
			"job":      randomCounts(r, 20, keep),
		}}
	}
	cases := map[string]layout{
		"ingest storage, one zone asked per partition": {sets: 8, approx: maxFromZones[uint64], build: func() []ingesterAnswer {
			var out []ingesterAnswer
			for p := range 8 {
				out = append(out, answer(p, "zone-a", 0.5))
			}
			return out
		}},
		"ingest storage, two zones equal": {sets: 8, approx: maxFromZones[uint64], build: func() []ingesterAnswer {
			var out []ingesterAnswer
			for p := range 8 {
				a := answer(p, "zone-a", 0.5)
				b := ingesterAnswer{set: p, zone: "zone-b", counts: map[string]map[string]uint64{}}
				for name, values := range a.counts {
					b.counts[name] = maps.Clone(values)
				}
				out = append(out, a, b)
			}
			return out
		}},
		"ingest storage, two zones, zone-b short": {sets: 8, approx: maxFromZones[uint64], build: func() []ingesterAnswer {
			var out []ingesterAnswer
			for p := range 8 {
				a := answer(p, "zone-a", 0.5)
				b := ingesterAnswer{set: p, zone: "zone-b", counts: map[string]map[string]uint64{}}
				for name, values := range a.counts {
					b.counts[name] = map[string]uint64{}
					for v, c := range values {
						if r.Float64() < 0.7 {
							b.counts[name][v] = uint64(r.IntN(int(c) + 1))
						}
					}
				}
				out = append(out, a, b)
			}
			return out
		}},
		"classic ring, 3 zones, RF 3": {sets: 1, approx: func(c map[string]uint64) uint64 { return approximateFromZones(3, 3, c) }, build: func() []ingesterAnswer {
			var out []ingesterAnswer
			for _, z := range []string{"zone-a", "zone-b", "zone-c"} {
				for range 3 {
					out = append(out, answer(0, z, 0.3))
				}
			}
			return out
		}},
		"classic ring, 3 zones, RF 2": {sets: 1, approx: func(c map[string]uint64) uint64 { return approximateFromZones(3, 2, c) }, build: func() []ingesterAnswer {
			var out []ingesterAnswer
			for _, z := range []string{"zone-a", "zone-b", "zone-c"} {
				for range 2 {
					out = append(out, answer(0, z, 0.3))
				}
			}
			return out
		}},
		"classic ring, no zones, RF 3": {sets: 1, approx: func(c map[string]uint64) uint64 { return approximateFromZones(1, 3, c) }, build: func() []ingesterAnswer {
			var out []ingesterAnswer
			for range 6 {
				out = append(out, answer(0, "", 0.4))
			}
			return out
		}},
		"some ingesters with no values": {sets: 4, approx: maxFromZones[uint64], build: func() []ingesterAnswer {
			return []ingesterAnswer{answer(0, "zone-a", 0.5), answer(1, "zone-a", 0), answer(2, "zone-a", 0.5), answer(3, "zone-a", 0)}
		}},
	}

	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			answers := c.build()
			want := mapMerge(answers, c.sets, c.approx)

			for _, perMsg := range []int{1, 7, 1000} {
				sources := func() []*sortedCardinalitySource {
					var out []*sortedCardinalitySource
					for _, a := range answers {
						out = append(out, &sortedCardinalitySource{set: a.set, zone: a.zone, stream: &sliceStream{msgs: sortedMessages(a, labelNames, perMsg)}})
					}
					return out
				}

				// The whole table.
				got, err := mergeSortedLabelValuesCardinality(context.Background(), sources(), labelNames, 0, c.approx)
				require.NoError(t, err)
				for _, res := range got {
					values := map[string]uint64{}
					var total uint64
					for _, v := range res.Top {
						values[v.Value] = v.SeriesCount
						total += v.SeriesCount
					}
					// Totals that round to 0 are kept, as today's merge keeps them.
					wantValues := want[res.LabelName]
					if len(wantValues) == 0 {
						wantValues = map[string]uint64{}
					}
					require.Equal(t, wantValues, values, "label %s, %d values per message", res.LabelName, perMsg)
					require.Equal(t, uint64(len(values)), res.ValuesCount)
					require.Equal(t, total, res.SeriesCount)
				}

				// The top 10, against today's sort and cut.
				got, err = mergeSortedLabelValuesCardinality(context.Background(), sources(), labelNames, 10, c.approx)
				require.NoError(t, err)
				for _, res := range got {
					all := []LabelValueCount{}
					for v, n := range want[res.LabelName] {
						all = append(all, LabelValueCount{Value: v, SeriesCount: n})
					}
					slices.SortFunc(all, func(a, b LabelValueCount) int {
						if a.SeriesCount != b.SeriesCount {
							return int(b.SeriesCount) - int(a.SeriesCount)
						}
						if a.Value < b.Value {
							return -1
						}
						return 1
					})
					require.Equal(t, all[:min(10, len(all))], res.Top, "label %s", res.LabelName)
					require.Equal(t, uint64(len(all)), res.ValuesCount)
				}
			}
		})
	}
}

func TestMergeSortedLabelValuesCardinality_Errors(t *testing.T) {
	labelNames := []string{"__name__"}

	t.Run("unsorted message", func(t *testing.T) {
		s := &sortedCardinalitySource{stream: &sliceStream{msgs: []*client.LabelValuesCardinalityResponse{{Items: []*client.LabelValueSeriesCount{{LabelName: "__name__", LabelValueSeries: map[string]uint64{"a": 1}}}}}}}
		_, err := mergeSortedLabelValuesCardinality(context.Background(), []*sortedCardinalitySource{s}, labelNames, 10, maxFromZones[uint64])
		require.ErrorContains(t, err, "unsorted")
	})

	outOfOrder := map[string][]*client.LabelValuesCardinalityResponse{
		"values out of order in a message": {{Items: []*client.LabelValueSeriesCount{{LabelName: "__name__", SortedValues: []string{"b", "a"}, SortedCounts: []uint64{1, 1}}}}},
		"value repeated in a message":      {{Items: []*client.LabelValueSeriesCount{{LabelName: "__name__", SortedValues: []string{"a", "a"}, SortedCounts: []uint64{1, 1}}}}},
		"values out of order across messages": {
			{Items: []*client.LabelValueSeriesCount{{LabelName: "__name__", SortedValues: []string{"b"}, SortedCounts: []uint64{1}}}},
			{Items: []*client.LabelValueSeriesCount{{LabelName: "__name__", SortedValues: []string{"a"}, SortedCounts: []uint64{1}}}},
		},
		"label names out of order": {{Items: []*client.LabelValueSeriesCount{
			{LabelName: "job", SortedValues: []string{"a"}, SortedCounts: []uint64{1}},
			{LabelName: "__name__", SortedValues: []string{"b"}, SortedCounts: []uint64{1}},
		}}},
	}
	for name, msgs := range outOfOrder {
		t.Run(name, func(t *testing.T) {
			ok := &sortedCardinalitySource{stream: &sliceStream{msgs: sortedMessages(ingesterAnswer{counts: map[string]map[string]uint64{"__name__": {"a": 1, "b": 2}}}, labelNames, 1)}}
			bad := &sortedCardinalitySource{set: 1, stream: &sliceStream{msgs: msgs}}
			_, err := mergeSortedLabelValuesCardinality(context.Background(), []*sortedCardinalitySource{ok, bad}, []string{"__name__", "job"}, 10, maxFromZones[uint64])
			require.ErrorContains(t, err, "out of order")
		})
	}

	t.Run("label name not asked for", func(t *testing.T) {
		s := &sortedCardinalitySource{stream: &sliceStream{msgs: []*client.LabelValuesCardinalityResponse{{Items: []*client.LabelValueSeriesCount{{LabelName: "job", SortedValues: []string{"a"}, SortedCounts: []uint64{1}}}}}}}
		_, err := mergeSortedLabelValuesCardinality(context.Background(), []*sortedCardinalitySource{s}, labelNames, 10, maxFromZones[uint64])
		require.ErrorContains(t, err, "not asked for")
	})

	t.Run("stream fails after it was chosen", func(t *testing.T) {
		ok := &sortedCardinalitySource{stream: &sliceStream{msgs: sortedMessages(ingesterAnswer{counts: map[string]map[string]uint64{"__name__": {"a": 1, "b": 2}}}, labelNames, 1)}}
		failing := &sortedCardinalitySource{set: 1, stream: &failingStream{msgs: sortedMessages(ingesterAnswer{counts: map[string]map[string]uint64{"__name__": {"a": 1}}}, labelNames, 1)}}
		_, err := mergeSortedLabelValuesCardinality(context.Background(), []*sortedCardinalitySource{ok, failing}, labelNames, 10, maxFromZones[uint64])
		require.ErrorIs(t, err, errFail)
	})
}

// failingStream returns its messages, then errFail.
type failingStream struct {
	msgs []*client.LabelValuesCardinalityResponse
}

func (s *failingStream) Recv() (*client.LabelValuesCardinalityResponse, error) {
	if len(s.msgs) == 0 {
		return nil, errFail
	}
	m := s.msgs[0]
	s.msgs = s.msgs[1:]
	return m, nil
}
