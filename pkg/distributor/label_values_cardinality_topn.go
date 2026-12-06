// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/grafana/dskit/concurrency"
	"github.com/grafana/dskit/httpgrpc"
	"github.com/grafana/dskit/ring"
	"github.com/grafana/dskit/tenant"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"golang.org/x/sync/errgroup"

	"github.com/grafana/mimir/pkg/cardinality"
	ingester_client "github.com/grafana/mimir/pkg/ingester/client"
)

// LabelValueCount is a label value and its series count.
type LabelValueCount struct {
	Value       string
	SeriesCount uint64
}

// LabelValuesTopN is one label name's top values by series count.
type LabelValuesTopN struct {
	LabelName string
	// ValuesCount is the number of distinct values with at least one series, and SeriesCount the sum of their counts.
	ValuesCount uint64
	SeriesCount uint64
	// Top holds the values with the most series, at most the limit, by count descending and then value ascending.
	Top []LabelValueCount
}

// LabelValuesCardinalityTopN returns, for each label name, the limit values with the most series, the number of
// values and the series total, and the tenant's series total. The ingesters send their counts in value order and
// the distributor merges them as they arrive, so it holds the top values and one message per ingester, never every
// value. A failure of an ingester after it was chosen fails the request.
func (d *Distributor) LabelValuesCardinalityTopN(ctx context.Context, labelNames []model.LabelName, matchers []*labels.Matcher, countMethod cardinality.CountMethod, limit int) (uint64, []LabelValuesTopN, error) {
	userID, err := tenant.TenantID(ctx)
	if err != nil {
		return 0, nil, err
	}
	if lbNamesLimit := d.limits.LabelValuesMaxCardinalityLabelNamesPerRequest(userID); len(labelNames) > lbNamesLimit {
		return 0, nil, httpgrpc.Errorf(http.StatusBadRequest, "label values cardinality request label names limit (limit: %d actual: %d) exceeded", lbNamesLimit, len(labelNames))
	}

	var (
		totalSeries uint64
		result      []LabelValuesTopN
	)
	group, gctx := errgroup.WithContext(ctx)
	group.Go(func() error {
		var err error
		result, err = d.labelValuesCardinalityTopN(gctx, labelNames, matchers, countMethod, limit)
		return err
	})
	group.Go(func() error {
		stats, err := d.UserStats(gctx, countMethod)
		if err == nil {
			totalSeries = stats.NumSeries
		}
		return err
	})
	if err := group.Wait(); err != nil {
		return 0, nil, err
	}
	return totalSeries, result, nil
}

func (d *Distributor) labelValuesCardinalityTopN(ctx context.Context, labelNames []model.LabelName, matchers []*labels.Matcher, countMethod cardinality.CountMethod, limit int) ([]LabelValuesTopN, error) {
	replicationSets, err := d.getIngesterReplicationSetsForQuery(ctx, matchers)
	if err != nil {
		return nil, err
	}
	if !d.cfg.IngestStorageConfig.Enabled && len(replicationSets) == 1 && replicationSets[0].ZoneCount() == 1 {
		replicationSets[0].MaxErrors = 0
	}
	// The ingesters answer each label name of the request in turn, so a repeated name would restart its values.
	labelNames = slices.Clone(labelNames)
	slices.Sort(labelNames)
	labelNames = slices.Compact(labelNames)
	req, err := toLabelValuesCardinalityRequest(labelNames, matchers, countMethod)
	if err != nil {
		return nil, err
	}
	req.Sorted = true

	sources, err := d.openSortedCardinalityStreams(ctx, replicationSets, req)
	if err != nil {
		return nil, err
	}
	defer func() {
		for _, s := range sources {
			s.close()
		}
	}()

	zonesTotal := 0
	if len(replicationSets) > 0 {
		zonesTotal = replicationSets[0].ZoneCount()
	}
	approx := func(countByZone map[string]uint64) uint64 {
		return approximateFromZones(zonesTotal, d.ingestersRing.ReplicationFactor(), countByZone)
	}
	if d.cfg.IngestStorageConfig.Enabled {
		approx = maxFromZones[uint64]
	}
	return mergeSortedLabelValuesCardinality(ctx, sources, req.LabelNames, limit, approx)
}

// sortedCardinalityStream is one ingester's sorted answer.
type sortedCardinalityStream interface {
	Recv() (*ingester_client.LabelValuesCardinalityResponse, error)
}

// sortedCardinalitySource reads one ingester's sorted answer, one value at a time.
type sortedCardinalitySource struct {
	set    int
	zone   string
	stream sortedCardinalityStream
	cancel func()

	msg      *ingester_client.LabelValuesCardinalityResponse
	item     int
	pos      int
	labelIdx int
	done     bool

	// The previous (label, value), to check that the answer is in order.
	started   bool
	prevLabel int
	prevValue string
}

func (s *sortedCardinalitySource) close() {
	if s.cancel != nil {
		s.cancel()
		s.cancel = nil
	}
}

func (s *sortedCardinalitySource) value() string { return s.msg.Items[s.item].SortedValues[s.pos] }
func (s *sortedCardinalitySource) count() uint64 { return s.msg.Items[s.item].SortedCounts[s.pos] }

// advance moves to the next value, receiving the next message when needed. labelIdx maps a label name to its place
// in the request, which is the order the ingesters send them in.
func (s *sortedCardinalitySource) advance(labelIdx map[string]int, first bool) error {
	if !first {
		s.pos++
	}
	for {
		if s.msg != nil {
			for s.item < len(s.msg.Items) {
				it := s.msg.Items[s.item]
				if len(it.SortedValues) != len(it.SortedCounts) || len(it.LabelValueSeries) > 0 {
					return fmt.Errorf("ingester sent an unsorted label values cardinality answer")
				}
				if s.pos < len(it.SortedValues) {
					idx, ok := labelIdx[it.LabelName]
					if !ok {
						return fmt.Errorf("ingester sent label name %q, which was not asked for", it.LabelName)
					}
					v := it.SortedValues[s.pos]
					if s.started && (idx < s.prevLabel || idx == s.prevLabel && v <= s.prevValue) {
						return fmt.Errorf("ingester sent label values cardinality out of order: %q after %q", v, s.prevValue)
					}
					s.started, s.prevLabel, s.prevValue = true, idx, v
					s.labelIdx = idx
					return nil
				}
				s.item++
				s.pos = 0
			}
		}
		msg, err := s.stream.Recv()
		if errors.Is(err, io.EOF) {
			s.done = true
			s.msg = nil
			return nil
		}
		if err != nil {
			return err
		}
		s.msg, s.item, s.pos = msg, 0, 0
	}
}

// less orders sources by their current (label, value).
func (s *sortedCardinalitySource) less(o *sortedCardinalitySource) bool {
	if s.labelIdx != o.labelIdx {
		return s.labelIdx < o.labelIdx
	}
	return s.value() < o.value()
}

type sourceHeap []*sortedCardinalitySource

func (h sourceHeap) Len() int           { return len(h) }
func (h sourceHeap) Less(i, j int) bool { return h[i].less(h[j]) }
func (h sourceHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *sourceHeap) Push(x any)        { *h = append(*h, x.(*sortedCardinalitySource)) }
func (h *sourceHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

// topValues keeps the limit values with the most series. Its root is the worst kept value.
type topValues []LabelValueCount

func worse(a, b LabelValueCount) bool {
	if a.SeriesCount != b.SeriesCount {
		return a.SeriesCount < b.SeriesCount
	}
	return a.Value > b.Value
}

func (h topValues) Len() int           { return len(h) }
func (h topValues) Less(i, j int) bool { return worse(h[i], h[j]) }
func (h topValues) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *topValues) Push(x any)        { *h = append(*h, x.(LabelValueCount)) }
func (h *topValues) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

type zoneCount struct {
	set   int
	zone  string
	count uint64
}

// mergeSortedLabelValuesCardinality merges sorted answers. For each value it adds the counts of the ingesters of the
// same replication set and zone, combines the zones of each set with approx, as labelValuesCardinalityConcurrentMap
// does, and adds the sets. limit <= 0 keeps every value.
func mergeSortedLabelValuesCardinality(ctx context.Context, sources []*sortedCardinalitySource, labelNames []string, limit int, approx func(map[string]uint64) uint64) ([]LabelValuesTopN, error) {
	labelIdx := make(map[string]int, len(labelNames))
	results := make([]LabelValuesTopN, len(labelNames))
	tops := make([]topValues, len(labelNames))
	for i, n := range labelNames {
		labelIdx[n] = i
		results[i].LabelName = n
	}

	h := make(sourceHeap, 0, len(sources))
	for _, s := range sources {
		if err := s.advance(labelIdx, true); err != nil {
			return nil, err
		}
		if !s.done {
			h = append(h, s)
		}
	}
	heap.Init(&h)

	var (
		same        []*sortedCardinalitySource
		zoneCounts  []zoneCount
		countByZone = make(map[string]uint64, 3)
		merged      uint64
	)
	for h.Len() > 0 {
		if merged++; merged%(64*1024) == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		same = append(same[:0], heap.Pop(&h).(*sortedCardinalitySource))
		for h.Len() > 0 && same[0].labelIdx == h[0].labelIdx && same[0].value() == h[0].value() {
			same = append(same, heap.Pop(&h).(*sortedCardinalitySource))
		}
		lbl, value := same[0].labelIdx, same[0].value()

		zoneCounts = zoneCounts[:0]
		for _, s := range same {
			zoneCounts = append(zoneCounts, zoneCount{s.set, s.zone, s.count()})
		}
		slices.SortFunc(zoneCounts, func(a, b zoneCount) int {
			if a.set != b.set {
				return a.set - b.set
			}
			return strings.Compare(a.zone, b.zone)
		})
		var total uint64
		for i := 0; i < len(zoneCounts); {
			clear(countByZone)
			j := i
			for ; j < len(zoneCounts) && zoneCounts[j].set == zoneCounts[i].set; j++ {
				countByZone[zoneCounts[j].zone] += zoneCounts[j].count
			}
			total += approx(countByZone)
			i = j
		}

		// A total that rounds to 0 on the classic ring is kept, as toResponse keeps it. Kept values are cloned because
		// the message they point into is dropped when its source moves on.
		r := &results[lbl]
		r.ValuesCount++
		r.SeriesCount += total
		v := LabelValueCount{SeriesCount: total}
		switch {
		case limit <= 0 || tops[lbl].Len() < limit:
			v.Value = strings.Clone(value)
			heap.Push(&tops[lbl], v)
		case worse(tops[lbl][0], LabelValueCount{Value: value, SeriesCount: total}):
			v.Value = strings.Clone(value)
			tops[lbl][0] = v
			heap.Fix(&tops[lbl], 0)
		}

		for _, s := range same {
			if err := s.advance(labelIdx, false); err != nil {
				return nil, err
			}
			if !s.done {
				heap.Push(&h, s)
			}
		}
	}

	for i := range results {
		top := []LabelValueCount(tops[i])
		slices.SortFunc(top, func(a, b LabelValueCount) int {
			if worse(a, b) {
				return 1
			}
			if worse(b, a) {
				return -1
			}
			return 0
		})
		results[i].Top = top
	}
	return results, nil
}

// openSortedCardinalityStreams opens one sorted stream per ingester chosen by the quorum of each replication set, and
// reads its first message before the quorum counts it, so that hedging and retries react to a real answer. Streams
// are rooted in ctx, so they outlive the quorum calls; the caller closes them.
func (d *Distributor) openSortedCardinalityStreams(ctx context.Context, replicationSets []ring.ReplicationSet, req *ingester_client.LabelValuesCardinalityRequest) ([]*sortedCardinalitySource, error) {
	quorumConfig := d.queryQuorumConfigForReplicationSets(ctx, replicationSets)

	var (
		mx        sync.Mutex
		sources   []*sortedCardinalitySource
		succeeded bool
	)
	defer func() {
		if !succeeded {
			for _, s := range sources {
				s.close()
			}
		}
	}()

	err := concurrency.ForEachJob(ctx, len(replicationSets), 0, func(jobCtx context.Context, setIdx int) error {
		open := func(_ context.Context, desc *ring.InstanceDesc, quorumCancel context.CancelCauseFunc) (*sortedCardinalitySource, error) {
			poolClient, err := d.ingesterPool.GetClientForInstance(*desc)
			if err != nil {
				quorumCancel(err)
				return nil, err
			}
			streamCtx, streamCancel := context.WithCancel(ctx)
			stream, err := poolClient.(ingester_client.IngesterClient).LabelValuesCardinality(streamCtx, req)
			if err != nil {
				streamCancel()
				quorumCancel(err)
				return nil, err
			}
			first, err := stream.Recv()
			if err != nil && !errors.Is(err, io.EOF) {
				streamCancel()
				quorumCancel(err)
				return nil, err
			}
			s := &sortedCardinalitySource{set: setIdx, zone: desc.Zone, cancel: func() { streamCancel(); quorumCancel(nil) }}
			if errors.Is(err, io.EOF) {
				s.stream = endedStream{}
			} else {
				s.stream = &firstMessageStream{first: first, rest: stream}
			}
			return s, nil
		}
		chosen, err := ring.DoUntilQuorumWithoutSuccessfulContextCancellation(jobCtx, replicationSets[setIdx], quorumConfig, open, func(s *sortedCardinalitySource) { s.close() })
		if err != nil {
			return err
		}
		mx.Lock()
		sources = append(sources, chosen...)
		mx.Unlock()
		return nil
	})
	if err != nil {
		return nil, err
	}
	succeeded = true
	return sources, nil
}

type endedStream struct{}

func (endedStream) Recv() (*ingester_client.LabelValuesCardinalityResponse, error) {
	return nil, io.EOF
}

// firstMessageStream returns a message already received, then the rest of the stream.
type firstMessageStream struct {
	first *ingester_client.LabelValuesCardinalityResponse
	rest  sortedCardinalityStream
}

func (s *firstMessageStream) Recv() (*ingester_client.LabelValuesCardinalityResponse, error) {
	if s.first != nil {
		m := s.first
		s.first = nil
		return m, nil
	}
	return s.rest.Recv()
}
