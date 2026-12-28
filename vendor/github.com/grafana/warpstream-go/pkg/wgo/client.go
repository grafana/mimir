package wgo

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
)

// ProduceAPIVersion is the Kafka Produce API version this client emits. v11
// matches franz-go's own negotiated default for ProduceRequest, addresses
// topics by name on the wire (so stale TopicIDs cannot mis-route), and is
// supported by every broker this client targets (vanilla Kafka 2.4+, Warpstream).
// Topic UUID is the addressing mode at v13+; bumping past v11 would make
// TopicID load-bearing and require dropping the topic name from requests,
// which we do not need today.
const ProduceAPIVersion int16 = 11

// apiVersionsMaxVersion caps the ApiVersions request, which franz-go sends
// before any version negotiation. WarpStream agents close the connection on
// v5 (sent from franz-go v1.22) instead of replying UNSUPPORTED_VERSION.
const apiVersionsMaxVersion int16 = 4

// WarpstreamClient is a produce-only Kafka client tailored to Warpstream's
// stateless-agent architecture. It exists because franz-go's standard produce
// path enforces vanilla Kafka's "Produce request must go to the partition
// leader" rule, which prevents hedging: in vanilla Kafka, sending the same
// batch to two brokers fails (NotLeaderForPartition).
//
// Warpstream is different — its agents are fully stateless, every agent can
// serve every partition at any time — and the produce contract this client
// exposes is at-least-once with no in-partition sequencing requirement, which
// makes duplicates tolerable.
//
// The client trades the vanilla-Kafka guarantee away in exchange for the
// ability to race a slow primary against a different agent and take
// whichever responds first.
//
// The design is the minimum machinery needed to do that hedging on top of
// normal produce traffic:
//
//   - An *AgentPool* watches Metadata and exposes the current set of
//     reachable agents plus the (Kafka-protocol-mandated) leader for each
//     partition. The pool is refreshed on a timer and on-demand when routing
//     finds no candidate; the produce path never waits for those fetches.
//   - A *PartitionAssignmentStrategy* turns the pool into a deterministic
//     primary/secondary mapping. Every client instance with the same pool
//     view picks the same secondary for a given partition, which keeps
//     hedge load predictable and analysable instead of random.
//   - A *ClusterBuffer* + per-agent *AgentBuffer* implement
//     linger-based batching keyed on the primary agent (not on partition,
//     as franz-go does), so a single Produce request to one agent can
//     carry batches for many partitions.
//   - A *Hedger* decides per-flush whether to actually send a hedge based
//     on rolling per-agent latency and error stats. Hedging is opt-in per
//     batch, not unconditional, so a healthy cluster pays no extra cost.
//   - The embedded *kgo.Client is reused for connection management,
//     Metadata, and SASL/TLS. We deliberately do not use franz-go's
//     producer state machine — its routing model would force per-partition
//     leader pinning that defeats the whole point.
//
// Embedding *kgo.Client also means callers can use any non-producer method
// (Ping, MetadataRequest, etc.) on a WarpstreamClient transparently.
//
// Safe for concurrent use.
type WarpstreamClient struct {
	*kgo.Client

	cfg     Config
	logger  kgo.Logger
	metrics *metrics

	// produceHooks are the produce-record lifecycle hooks driven on this
	// client's own produce path.
	produceHooks produceHooks

	pool           *AgentPool
	tracker        *CachedAgentStatsTracker
	demoter        *Demoter
	directProducer *KafkaDirectProducer
	hedger         *Hedger
	buffer         *ClusterBuffer[routedTopicPartitionRecords]

	// refreshCtx is canceled by Close. It both signals the background
	// refresh goroutine to exit and interrupts any in-flight Refresh.
	refreshCtx    context.Context
	refreshCancel context.CancelFunc
	closeOnce     sync.Once
	refreshWG     sync.WaitGroup

	// refreshNowCh is a size-1 nudge from the produce path to the refresh
	// goroutine. Sends never block: while one nudge is pending, additional
	// nudges coalesce. A nudge arriving during a refresh can queue one
	// follow-up refresh after the cooldown.
	refreshNowCh chan struct{}
}

// NewWarpstreamClient wires every component of the produce path. Config starts
// from DefaultConfig and is overridden by opts. The initial AgentPool refresh
// is synchronous: if Metadata cannot be reached on startup we fail fast rather
// than serving traffic against an empty pool.
//
// logger is used both for the client's own logs and installed on the embedded
// franz-go client, so the two share a single logger. A nil logger disables logging.
func NewWarpstreamClient(logger kgo.Logger, reg prometheus.Registerer, opts ...Opt) (*WarpstreamClient, error) {
	if logger == nil {
		logger = nopLogger{}
	}

	cfg := NewConfig(opts...)
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid warpstream client config: %w", err)
	}

	kgoClient, err := newKgoClient(cfg, logger, reg)
	if err != nil {
		return nil, fmt.Errorf("creating kgo client: %w", err)
	}

	m := newMetrics(reg)
	m.bufferMaxBytes.Set(float64(cfg.BatchMaxBytes))
	pool := NewAgentPool(kgoClient)
	_, dropped, err := pool.refresh(context.Background())
	if err != nil {
		kgoClient.Close()
		return nil, fmt.Errorf("initial agent pool refresh: %w", err)
	}

	innerTracker := NewAverageAgentStatsTracker()
	tracker := NewCachedAgentStatsTracker(NewObservedAgentStatsTracker(innerTracker, m), cfg.ClusterStatsTTL)

	directProducer := NewKafkaDirectProducer(kgoClient, pool.TopicID, ProduceAPIVersion, cfg.DirectProducer, m)
	// Tracker observes each per-attempt outcome directly. Cross-agent
	// retry is handled by the Hedger as part of its per-call wave loop,
	// so the agent stats here reflect per-attempt quality and the Hedger
	// reacts to it without a layered retry mechanism dampening the signal.
	trackingProducer := NewTrackingProducer(directProducer, tracker)

	refreshCtx, refreshCancel := context.WithCancel(context.Background())
	c := &WarpstreamClient{
		cfg:            cfg,
		logger:         logger,
		metrics:        m,
		produceHooks:   newProduceHooks(cfg.Hooks),
		Client:         kgoClient,
		pool:           pool,
		tracker:        tracker,
		directProducer: directProducer,
		refreshCtx:     refreshCtx,
		refreshCancel:  refreshCancel,
		refreshNowCh:   make(chan struct{}, 1),
	}
	// Publish the excluded-leader count and do not nudge: the refresh goroutine starts below.
	// The periodic tick fetches the next snapshot.
	c.noteLeaderDrops(dropped, false)
	c.noteAgentAddresses(addressStats{}, false)
	// Demoter sits on top of the lazy pool strategy so refresh-driven
	// agent-pool changes flow through transparently while the Demoter's
	// per-agent probe-timing state persists across refreshes.
	lazy := NewLazyPartitionAssignmentStrategy(pool.Strategy)
	c.demoter = NewDemoter(lazy, tracker, cfg.HealthCheck, cfg.Demoter, logger, reg)
	c.hedger = NewHedger(trackingProducer, tracker, c.demoter, cfg.HealthCheck, cfg.Hedger, cfg.Linger, cfg.BatchMaxBytes, m, logger)
	c.buffer = NewClusterBuffer[routedTopicPartitionRecords](bufferPrimary, cfg.Linger, cfg.BatchMaxBytes, c.flushBatch, m, reg)
	c.startBackgroundRefresh()
	return c, nil
}

// Produce buffers record and invokes promise once it has been
// acknowledged or failed. Cancelling ctx detaches the caller; the record
// is still produced in the background.
//
// Record ownership: the caller must not mutate record until promise fires by
// completion (an ack or terminal failure). After that the record is safe to
// reuse, reset, or pool — the client has captured it and never reads it again,
// including on any still-in-flight hedge attempt. Cancelling ctx is not a
// completion: it detaches the caller while the background produce keeps the
// record, so a record whose produce was cancelled must not be reused.
func (c *WarpstreamClient) Produce(ctx context.Context, record *kgo.Record, promise func(*kgo.Record, error)) {
	// Seed the record's parent context (like franz-go).
	ensureRecordContext(record, ctx)

	// Buffered hooks may add trace headers and must run even if the record is rejected.
	if c.produceHooks.enabled() {
		c.produceHooks.fireBuffered(record)
	}

	// Match franz-go's completion order: fields, unbuffered hook, then promise.
	// Wrapping every completion also covers rejections.
	userPromise := promise
	promise = func(r *kgo.Record, err error) {
		setProducedRecordFields(r)
		c.produceHooks.fireUnbuffered(r, err)
		userPromise(r, err)
	}

	c.metrics.produceRecordsTotal.Inc()

	if singleRecordBatchEstimateBytes(record) > int64(c.cfg.BatchMaxBytes) {
		c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedRecordTooLarge).Inc()
		promise(record, errRecordTooLarge(record))
		return
	}

	routed, err := c.routeRecord(record, func(res ProduceResult) {
		resErr := recordErrFromResult(res, record.Topic, record.Partition)
		if resErr == nil {
			record.Attrs = producedRecordAttrs(res, record.Topic, record.Partition)
		} else {
			// Failures after routing count here, including cancellation before a send.
			// Size and routing rejections are counted separately.
			c.metrics.produceRecordsFailedTotal.Inc()
		}
		promise(record, resErr)
	})
	if err != nil {
		c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned).Inc()
		promise(record, err)
		return
	}

	// An unset timestamp must stay unset on routing failure so a retry can
	// use a fresh produce time.
	ensureRecordTimestamp(record, time.Now())
	c.buffer.Add(ctx, routed)
}

// ProduceSync produces records and blocks until each has been
// acknowledged or failed. Results are in input order; each record has its
// own outcome. Cancelling ctx detaches the caller, not the in-flight produce.
//
// Record ownership: when ProduceSync returns by completion (every record acked
// or terminally failed), the records are safe to reuse, reset, or pool — the
// client has captured them and never reads them again, including on any
// still-in-flight hedge attempt. A ctx cancellation is not a completion: it
// detaches the caller while the background produce keeps the records, so records
// whose produce was cancelled must not be reused.
func (c *WarpstreamClient) ProduceSync(ctx context.Context, records []*kgo.Record) kgo.ProduceResults {
	if len(records) == 0 {
		return nil
	}
	c.metrics.produceRecordsTotal.Add(float64(len(records)))

	// Seed each record's parent context (like franz-go) and fire the buffered
	// hook for every record up front, before any rejection.
	hasProduceHooks := c.produceHooks.enabled()
	for _, r := range records {
		ensureRecordContext(r, ctx)
		if hasProduceHooks {
			c.produceHooks.fireBuffered(r)
		}
	}

	results := make(kgo.ProduceResults, len(records))

	// Every return path finishes writing results before this defer runs.
	// Hooks see finalized fields and errors, in input order.
	defer func() {
		for i, r := range records {
			setProducedRecordFields(r)
			if hasProduceHooks {
				c.produceHooks.fireUnbuffered(r, results[i].Err)
			}
		}
	}()

	var (
		okRecords []*kgo.Record
		okIndices []int
		wg        sync.WaitGroup
	)
	for i, r := range records {
		if singleRecordBatchEstimateBytes(r) > int64(c.cfg.BatchMaxBytes) {
			c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedRecordTooLarge).Inc()
			results[i] = kgo.ProduceResult{Record: r, Err: errRecordTooLarge(r)}
			continue
		}
		okRecords = append(okRecords, r)
		okIndices = append(okIndices, i)
	}
	if len(okRecords) == 0 {
		return results
	}

	wg.Add(len(okRecords))
	// Last input index for each pointer. Completions write that slot only.
	indexOf := make(map[*kgo.Record]int, len(okRecords))
	for _, idx := range okIndices {
		indexOf[records[idx]] = idx
	}
	// A repeated pointer shares that slot's outcome. Copy it to the other
	// positions on return, before the unbuffered hooks above.
	if len(indexOf) < len(okRecords) {
		defer func() {
			for _, idx := range okIndices {
				canon := indexOf[records[idx]]
				if idx != canon {
					results[idx] = results[canon]
				}
			}
		}()
	}
	write := func(recs []*kgo.Record, err error) {
		for _, r := range recs {
			results[indexOf[r]] = kgo.ProduceResult{Record: r, Err: err}
			wg.Done()
		}
	}

	routed, rejected := c.routeRecords(okRecords, func(groupRecords []*kgo.Record) func(ProduceResult) {
		return perPartitionDone(groupRecords[0].Topic, groupRecords[0].Partition, groupRecords, func(err error) {
			if err != nil {
				// Failures here apply to the whole routed partition group.
				// Size and routing rejections are counted separately.
				c.metrics.produceRecordsFailedTotal.Add(float64(len(groupRecords)))
			}
			write(groupRecords, err)
		})
	})

	if len(rejected) > 0 {
		for _, rg := range rejected {
			c.metrics.produceRecordsRejectedTotal.WithLabelValues(produceRejectedNoAgentAssigned).Add(float64(len(rg.records)))
			write(rg.records, rg.err)
		}
	}
	if len(routed) == 0 {
		return results
	}

	// Stamp only accepted records with unset timestamps, using one shared now.
	now := time.Now()
	for _, g := range routed {
		for _, r := range g.item.records {
			ensureRecordTimestamp(r, now)
		}
	}

	c.buffer.MultiAdd(ctx, routed)
	wg.Wait()
	return results
}

// flushBatch encodes the primary batches and runs the Hedger with WriteTimeout.
func (c *WarpstreamClient) flushBatch(ctx context.Context, nodeID int32, partitions []routedTopicPartitionRecords) ProduceResult {
	// Capture caller-owned records before starting the Hedger. Hedge merges
	// decode these bytes into new records, so they never read the caller's records.
	encoded := make([]routedEncodedTopicPartitionRecords, 0, len(partitions))
	for _, p := range partitions {
		if len(p.records) == 0 {
			continue
		}
		encoded = append(encoded, routedEncodedTopicPartitionRecords{
			encodedTopicPartitionRecords: newEncodedTopicPartitionRecords(p.topic, p.partition, p.records),
			nodeID:                       p.nodeID,
			nodeState:                    p.nodeState,
		})
	}

	flushCtx, cancel := context.WithTimeout(ctx, c.cfg.WriteTimeout)
	defer cancel()
	res := c.hedger.ProduceSync(flushCtx, nodeID, encoded)

	// Return metadata instead of modifying records here: cancellation may
	// have already completed the caller while this flush is still running.
	if len(encoded) > 0 {
		res.compressionTypes = make(map[topicPartition]uint8, len(encoded))
		for _, e := range encoded {
			res.compressionTypes[topicPartition{topic: e.topic, partition: e.partition}] = e.compressionType
		}
	}

	return res
}

// BufferedProduceBytes returns the bytes of all records awaiting ack.
func (c *WarpstreamClient) BufferedProduceBytes() int64 {
	return c.buffer.BufferedBytes()
}

// BufferedProduceRecords returns the count of records awaiting ack.
func (c *WarpstreamClient) BufferedProduceRecords() int64 {
	return c.buffer.BufferedRecords()
}

// SetTestProduceResponseHook installs a hook fired after every Broker.Request
// completes (primary or hedge attempt) inside KafkaDirectProducer. The hook
// runs synchronously on the per-attempt goroutine and may block — useful for
// tests that simulate per-agent latency. Production code does not set this.
func (c *WarpstreamClient) SetTestProduceResponseHook(fn func(ctx context.Context, nodeID int32, resp *kmsg.ProduceResponse, err error)) {
	c.directProducer.onProduceResponse = fn
}

// Close stops the background metadata refresh, flushes pending batches, and
// closes the underlying kgo.Client. Idempotent.
func (c *WarpstreamClient) Close() {
	c.closeOnce.Do(func() {
		c.refreshCancel()
		c.refreshWG.Wait()
		c.buffer.Close()
		c.hedger.Close()
		c.Client.Close()
	})
}

// refreshBackoff paces on-demand Metadata fetches. The delay starts at floor,
// grows after each on-demand fetch up to ceiling, and returns to floor when a
// periodic fetch runs.
type refreshBackoff struct {
	floor   time.Duration
	ceiling time.Duration
	delay   time.Duration
}

func newRefreshBackoff(floor, ceiling time.Duration) refreshBackoff {
	return refreshBackoff{floor: floor, ceiling: ceiling, delay: floor}
}

func (b *refreshBackoff) current() time.Duration { return b.delay }

func (b *refreshBackoff) advance() {
	// time.Duration is an int64. Doubling past MaxInt64 wraps negative.
	// At or below half the ceiling, delay*2 still fits and stays within it.
	if b.delay > b.ceiling/2 {
		b.delay = b.ceiling
		return
	}
	b.delay *= 2
}

func (b *refreshBackoff) reset() {
	b.delay = b.floor
}

// startBackgroundRefresh owns every post-startup AgentPool.Refresh: the
// periodic ticker and on-demand nudges from triggerRefresh. One owner means
// Refresh is never concurrent. refreshCtx (cancelled by Close) stops the loop,
// interrupts an in-flight Refresh, and aborts the cooldown. We rely on kgo's
// per-attempt RequestTimeoutOverhead and overall retry policy rather than
// adding a separate per-refresh deadline.
func (c *WarpstreamClient) startBackgroundRefresh() {
	c.refreshWG.Add(1)
	go func() {
		defer c.refreshWG.Done()
		ticker := time.NewTicker(c.cfg.MetadataRefreshInterval)
		defer ticker.Stop()
		backoff := newRefreshBackoff(c.cfg.OnDemandMetadataRefreshInterval, c.cfg.MetadataRefreshInterval)
		for {
			periodic := false
			select {
			case <-c.refreshCtx.Done():
				return
			case <-c.refreshNowCh:
			case <-ticker.C:
				// A nudge queued at the same instant wins. At the ceiling the
				// cooldown ends as the tick lands, and taking the tick would
				// reset the delay.
				select {
				case <-c.refreshNowCh:
				default:
					periodic = true
				}
			}

			if periodic {
				c.refreshPool(metadataRefreshTriggerPeriodic)
				// A nudge queued during this fetch must not start another after Close.
				if c.refreshCtx.Err() != nil {
					return
				}
				backoff.reset()
				continue
			}
			ticker.Reset(c.cfg.MetadataRefreshInterval)
			startedAt := time.Now()
			c.refreshPool(metadataRefreshTriggerOnDemand)
			c.waitRefreshCooldown(backoff.current(), time.Since(startedAt))
			// Return before select can take the nudge the fetch just queued.
			if c.refreshCtx.Err() != nil {
				return
			}
			backoff.advance()
		}
	}()
}

// triggerRefresh asks the refresh goroutine to fetch Metadata soon. Never
// blocks: if a refresh is already pending the nudge is dropped.
func (c *WarpstreamClient) triggerRefresh() {
	select {
	case c.refreshNowCh <- struct{}{}:
	default:
	}
}

// refreshPool fetches Metadata and applies the snapshot. Failures are logged
// and leave the previous snapshot in place.
func (c *WarpstreamClient) refreshPool(trigger metadataRefreshTrigger) {
	before := c.pool.Agents()
	beforeAddresses := c.pool.addresses()
	removed, dropped, err := c.pool.refresh(c.refreshCtx)
	c.metrics.observeMetadataRefresh(trigger, before, c.pool.Agents(), err)
	if err != nil {
		log(c.logger, kgo.LogLevelWarn, "warpstream client metadata refresh failed", "err", err)
		return
	}
	if len(removed) > 0 {
		c.tracker.PurgeAgents(removed)
	}
	c.demoter.Refresh(c.pool.Agents())
	c.noteAgentAddresses(beforeAddresses, membershipChanged(before, c.pool.Agents()))
	// Nudge so a stand-in does not wait for the next periodic tick. Produce does
	// not block. The refresh loop paces the follow-up.
	c.noteLeaderDrops(dropped, true)
}

// noteLeaderDrops publishes the excluded-leader count and logs it when it is
// above zero. nudge asks for another fetch. The gauge is set even at zero so it
// clears when the exclusion does.
func (c *WarpstreamClient) noteLeaderDrops(dropped leaderDrops, nudge bool) {
	c.metrics.agentPoolExcludedLeaders.Set(float64(dropped.Count))
	if dropped.Count == 0 {
		return
	}
	log(c.logger, kgo.LogLevelWarn, "warpstream agentpool: leaders excluded from map",
		"count", dropped.Count,
		"first_topic", dropped.Topic,
		"first_partition", dropped.Partition,
		"first_node_id", dropped.NodeID)
	if nudge {
		c.triggerRefresh()
	}
}

// noteAgentAddresses publishes the unique/shared agent split and logs when some
// agents share an address. It logs on a membership change or when the summary
// moved, because a membership change only compares NodeIDs and misses agents
// that keep their NodeID but change address. prev is the snapshot from before
// this refresh; the zero value on the constructor refresh logs a shared state
// at startup.
func (c *WarpstreamClient) noteAgentAddresses(prev addressStats, agentsChanged bool) {
	cur := c.pool.addresses()
	c.metrics.observeAgentAddresses(cur)
	if cur.shared == 0 || (!agentsChanged && cur == prev) {
		return
	}
	log(c.logger, kgo.LogLevelWarn, "warpstream agentpool: agents share an address",
		"agents", cur.agents,
		"agents_sharing_address", cur.shared,
		"distinct_addresses", cur.addresses,
		"top_shared_address", cur.top.String(),
		"top_shared_address_agents", cur.topAgents)
}

// waitRefreshCooldown sleeps out the rest of delay. Time already spent
// fetching counts. Close cancels refreshCtx and the wait returns.
func (c *WarpstreamClient) waitRefreshCooldown(delay, elapsed time.Duration) {
	remaining := delay - elapsed
	if remaining <= 0 {
		return
	}
	t := time.NewTimer(remaining)
	defer t.Stop()
	select {
	case <-c.refreshCtx.Done():
	case <-t.C:
	}
}

type rejectedTopicPartitionRecords struct {
	topicPartitionRecords
	err error
	// miss is why the lookup found no agent, for the routing-miss counter.
	miss routingMissReason
}

// routedGroup is a routed partition group plus how its agent was chosen.
type routedGroup struct {
	promised[routedTopicPartitionRecords]
	outcome routeOutcome
}

// routeRecords routes each partition once. A partition with no candidate is
// returned unsent. The first miss requests a metadata refresh.
func (c *WarpstreamClient) routeRecords(records []*kgo.Record, doneFor func(groupRecords []*kgo.Record) func(ProduceResult)) ([]promised[routedTopicPartitionRecords], []rejectedTopicPartitionRecords) {
	groups := make(map[topicPartition]*routedGroup)
	order := make([]topicPartition, 0)
	var rejectedByKey map[topicPartition]int
	var rejected []rejectedTopicPartitionRecords

	for _, r := range records {
		key := topicPartition{topic: r.Topic, partition: r.Partition}
		if g, ok := groups[key]; ok {
			g.item.records = append(g.item.records, r)
			continue
		}
		if rejectedByKey != nil {
			if i, ok := rejectedByKey[key]; ok {
				rejected[i].records = append(rejected[i].records, r)
				continue
			}
		}

		cands, outcome := c.demoter.candidatesWithRoute(r.Topic, r.Partition, 1)
		if len(cands) == 0 {
			if rejectedByKey == nil {
				rejectedByKey = make(map[topicPartition]int)
				c.triggerRefresh()
			}
			rejectedByKey[key] = len(rejected)
			rejected = append(rejected, rejectedTopicPartitionRecords{
				topicPartitionRecords: topicPartitionRecords{
					topic:     r.Topic,
					partition: r.Partition,
					records:   []*kgo.Record{r},
				},
				err:  fmt.Errorf("no agent assigned for topic %q partition %d", r.Topic, r.Partition),
				miss: outcome.missReason(),
			})
			continue
		}

		groups[key] = &routedGroup{
			promised: promised[routedTopicPartitionRecords]{
				item: routedTopicPartitionRecords{
					topicPartitionRecords: topicPartitionRecords{
						topic:     r.Topic,
						partition: r.Partition,
						records:   []*kgo.Record{r},
					},
					nodeID:    cands[0].NodeID,
					nodeState: cands[0].State,
				},
			},
			outcome: outcome,
		}
		order = append(order, key)
	}

	var (
		routes [routeSourceCount]int
		misses [routingMissCount]int
	)
	out := make([]promised[routedTopicPartitionRecords], 0, len(order))
	for _, key := range order {
		g := groups[key]
		g.done = doneFor(g.item.records)
		out = append(out, g.promised)
		if src, ok := g.outcome.routeSource(); ok {
			routes[src] += len(g.item.records)
		}
	}
	for i := range rejected {
		misses[rejected[i].miss] += len(rejected[i].records)
	}
	for src, n := range routes {
		if n > 0 {
			c.metrics.partitionRoutes[src].Add(float64(n))
		}
	}
	for reason, n := range misses {
		if n > 0 {
			c.metrics.routingMisses[reason].Add(float64(n))
		}
	}
	return out, rejected
}

// routeRecord is the single-record specialisation of routeRecords: it
// skips the per-partition map and avoids heap-allocating an intermediate
// group. Returns an error if the record's partition has no known candidate.
func (c *WarpstreamClient) routeRecord(record *kgo.Record, done func(ProduceResult)) (promised[routedTopicPartitionRecords], error) {
	cands, outcome := c.demoter.candidatesWithRoute(record.Topic, record.Partition, 1)
	if len(cands) == 0 {
		c.metrics.routingMisses[outcome.missReason()].Inc()
		c.triggerRefresh()
		return promised[routedTopicPartitionRecords]{}, fmt.Errorf("no agent assigned for topic %q partition %d", record.Topic, record.Partition)
	}
	if src, ok := outcome.routeSource(); ok {
		c.metrics.partitionRoutes[src].Inc()
	}
	return promised[routedTopicPartitionRecords]{
		item: routedTopicPartitionRecords{
			topicPartitionRecords: topicPartitionRecords{
				topic:     record.Topic,
				partition: record.Partition,
				records:   []*kgo.Record{record},
			},
			nodeID:    cands[0].NodeID,
			nodeState: cands[0].State,
		},
		done: done,
	}, nil
}

// perPartitionDone reports one partition's outcome and sets its records'
// Attrs on success.
func perPartitionDone(topic string, partition int32, records []*kgo.Record, user func(error)) func(ProduceResult) {
	return func(res ProduceResult) {
		err := recordErrFromResult(res, topic, partition)
		if err == nil {
			// On success, all records in a split group get the first completed chunk's
			// codec. Other chunks may have used a different codec; see the README.
			attrs := producedRecordAttrs(res, topic, partition)
			for _, r := range records {
				r.Attrs = attrs
			}
		}
		user(err)
	}
}

// recordErrFromResult resolves a produce result to the error to surface for one
// (topic, partition).
func recordErrFromResult(res ProduceResult, topic string, partition int32) error {
	// The merged response is authoritative when present: it carries
	// one terminal entry per partition (resolved or synthesized), so
	// a partition that actually succeeded must report success even
	// when res.err says some peer partition failed.
	if res.resp == nil {
		if res.err != nil {
			return res.err
		}
		return errEmptyProduceResult
	}
	err := partitionErrorFromResp(res.resp, topic, partition)
	// A retriable kerr surfaced here means the Hedger exhausted its
	// retry budget; wrap with kgo.ErrRecordTimeout to match franz-go's
	// retry-exhausted contract while keeping the specific kerr in
	// the chain. Direct type assertion — partitionErrorFromResp only ever
	// returns nil or *kerr.Error.
	if ke, _ := err.(*kerr.Error); ke != nil && ke.Retriable {
		err = fmt.Errorf("%w: %w", kgo.ErrRecordTimeout, err)
	}
	return err
}

// newKgoClient constructs the kgo.Client used by the WarpstreamClient for
// connection management and metadata. It wires the kprom transport-metrics
// hook (registered on reg) alongside any caller hooks from cfg.
func newKgoClient(cfg Config, logger kgo.Logger, reg prometheus.Registerer) (*kgo.Client, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Address...),
		kgo.ClientID(cfg.ClientID),
		kgo.WithLogger(logger),
		kgo.DialTimeout(cfg.DialTimeout),
		kgo.RequestTimeoutOverhead(cfg.WriteTimeout),
		kgo.MetadataMinAge(cfg.MetadataRefreshInterval),
		kgo.MetadataMaxAge(cfg.MetadataRefreshInterval),

		// Disable franz-go's own buffered-records / buffered-bytes caps. The
		// produce path is enforced one level up.
		kgo.MaxBufferedRecords(math.MaxInt),
		kgo.MaxBufferedBytes(0),

		// Treat first-read EOF as retryable. By default kgo classifies it as
		// likely SASL/TLS misconfig and refuses to retry; we know our config
		// (long-lived produce-only client, validated at startup) so the
		// "busy broker drops the connection" interpretation applies — retry.
		kgo.AlwaysRetryEOF(),

		// Mirror the warpstream-side producer settings so direct Produce calls
		// on the embedded kgo.Client (e.g. benchmarks, tests) honour the same
		// batching configuration. The wrapping ProduceSync path does not use
		// kgo's producer, so these are no-ops in normal operation.
		kgo.ProducerLinger(cfg.Linger),
		kgo.ProducerBatchMaxBytes(cfg.BatchMaxBytes),

		// Pin Produce to ProduceAPIVersion: our wire builders set
		// req.Version explicitly, but kgo.Broker.Request overrides it
		// to the negotiated max. Without this cap, brokers supporting
		// v13+ would receive UUID-only requests/responses, which our
		// per-partition error/response matching (keyed by topic name)
		// can't decode.
		kgo.MaxVersions(produceMaxVersions()),
	}
	if cfg.Dialer != nil {
		opts = append(opts, kgo.Dialer(cfg.Dialer))
	}
	if cfg.TLSEnabled {
		opts = append(opts, kgo.DialTLSConfig(cfg.TLSConfig))
	}
	opts = append(opts, cfg.SASLOptions...)

	// kprom tracks the transport-level metrics. The filtering registerer drops
	// the producer-state metrics this client tracks itself. Caller hooks are appended on top.
	kpromMetrics := newKpromMetrics(newFilteringRegisterer(reg, kpromProducerStateMetricNames...))
	hooks := append([]kgo.Hook{kpromMetrics}, cfg.Hooks...)
	opts = append(opts, kgo.WithHooks(hooks...))

	return kgo.NewClient(opts...)
}

// produceMaxVersions returns a kversion.Versions snapshot identical to
// kgo's default kversion.Stable() except Produce is capped at
// ProduceAPIVersion so kgo's per-request version negotiation can't
// promote us past the wire format we generate and parse, and ApiVersions
// is capped at apiVersionsMaxVersion.
func produceMaxVersions() *kversion.Versions {
	v := kversion.Stable()
	v.SetMaxKeyVersion(kmsg.Produce.Int16(), ProduceAPIVersion)
	v.SetMaxKeyVersion(kmsg.ApiVersions.Int16(), apiVersionsMaxVersion)
	return v
}

// errRecordTooLarge wraps kerr.MessageTooLarge so errors.Is matches. The
// reported byte count is the wire-encoded estimate — what we actually
// compared against BatchMaxBytes — to make the value directly comparable
// to the configured cap.
func errRecordTooLarge(r *kgo.Record) error {
	return fmt.Errorf("%w (uncompressed_bytes=%d)", kerr.MessageTooLarge, singleRecordBatchEstimateBytes(r))
}

// nopLogger is a kgo.Logger that discards all messages.
type nopLogger struct{}

func (nopLogger) Level() kgo.LogLevel              { return kgo.LogLevelNone }
func (nopLogger) Log(kgo.LogLevel, string, ...any) {}

// log emits msg through logger only when level is enabled, matching how the
// embedded franz-go client gates its own logs by Logger.Level().
func log(logger kgo.Logger, level kgo.LogLevel, msg string, keyvals ...any) {
	if level <= logger.Level() {
		logger.Log(level, msg, keyvals...)
	}
}
