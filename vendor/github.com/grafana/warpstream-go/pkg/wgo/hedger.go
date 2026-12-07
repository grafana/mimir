package wgo

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// HedgerConfig holds the Hedger-specific timing knobs. The health
// classification thresholds (slow/faulty cutoffs, max-fraction guards)
// live on HealthCheckConfig because they are shared with the Demoter.
type HedgerConfig struct {
	// MinHedgeDelay is the floor on the dynamically-computed hedge delay.
	// The delay is otherwise the cluster baseline latency.
	MinHedgeDelay time.Duration

	// MaxHedgeAgents caps the distinct agents tried per partition per
	// ProduceSync, counting the primary.
	MaxHedgeAgents int
}

type hedgeTrigger int8

const (
	hedgeTriggerLatency hedgeTrigger = iota
	hedgeTriggerPrimaryFailure
	hedgeTriggerDemotedProbe
	hedgeTriggerCount
)

const (
	hedgeTriggerLabelLatency        = "latency"
	hedgeTriggerLabelPrimaryFailure = "primary_failure"
	hedgeTriggerLabelDemotedProbe   = "demoted_probe"
)

// hedgeCause is why shouldHedge allows a proactive race. A cascade that follows
// a primary failure is not proactive, so it has no cause here.
type hedgeCause int8

const (
	hedgeCauseLatency hedgeCause = iota
	hedgeCauseDemotedProbe
)

// hedgeDecision is the result of shouldHedge: whether a proactive race may
// start, how long to wait before it, and why.
type hedgeDecision struct {
	delay    time.Duration
	eligible bool
	cause    hedgeCause
}

func (d hedgeDecision) trigger() hedgeTrigger {
	if d.cause == hedgeCauseDemotedProbe {
		return hedgeTriggerDemotedProbe
	}
	return hedgeTriggerLatency
}

// produceStop is why a hedge cascade ended. Cancellation is a stop but not a
// failure reason: the produce still returns the cancel error.
type produceStop int8

const (
	produceStopNone produceStop = iota
	produceStopNoAlternate
	produceStopListDrained
	produceStopBudgetCap
	produceStopTerminalError
	produceStopWriteTimeout
	produceStopCanceled
	produceStopInternal
)

func (s produceStop) exhausted() bool {
	return s == produceStopNoAlternate || s == produceStopListDrained || s == produceStopBudgetCap
}

// Hedger orchestrates produce attempts across multiple agents for the
// same batch of partitions. The whole "retry on a different agent,
// possibly fire a hedge to race the primary, give up when
// MaxHedgeAgents is reached" story lives here; the layer below
// (TrackingProducer → KafkaDirectProducer) is a single per-attempt
// produce with no retry of its own.
//
// ProduceSync fires the primary leg and then waits for one of three outcomes:
//
//  1. Primary returns first with full success → return its response
//     verbatim. No hedging machinery is touched.
//  2. Primary returns first with a failure or partial result → call
//     runHedgingAttempts, which retries the partitions across other
//     agents.
//  3. the hedge decision's delay is 0, or the hedge timer fires before the
//     primary returns → call runHedgingAttemptsAndRaceWithPrimary, which
//     runs the fallback waves alongside the still-in-flight primary and
//     merges whichever finishes first. A zero delay does not imply a probe,
//     so the trigger is read from the decision.
//
// Per-partition fanout lives inside runHedgingAttempt: each wave picks
// the next per-partition candidate (so partitions whose strategy
// orderings differ end up at different agents in the same wave), groups
// by chosen agent, and fans out concurrently through hedgeBuffer.
//
// Hedge-decision details:
//   - shouldHedge consults the rolling per-agent stats (same window the
//     Demoter uses via HealthCheckConfig) for primaryID specifically. A
//     healthy primary still hedges, just with a longer delay (baseline ×
//     SlowMultiplier). shouldHedge returns eligible=false only when a
//     suppression gate trips: no agent stats, no cluster stats, or the
//     cluster slow/faulty fraction is too high to hedge safely.
//   - shouldHedge's leading check forces delay=0 with cause demoted_probe: when
//     routing surfaced primaryID as AgentStateDemoted (a probe), we expect
//     it to fail, so we don't pay the full delay before the fallback.
//
// hedge_wins_total counts every produce whose winning response came from
// the secondary fanout — both the timer-fired race and cascade retries
// (primary failed first, a secondary then succeeded).
//
// Inner must be wrapped by a TrackingProducer so every attempt —
// primary and fallback — contributes to the rolling agent stats window.
type Hedger struct {
	inner    DirectProducer
	tracker  AgentStatsReader
	strategy PartitionAssignmentStrategy
	health   HealthCheckConfig
	cfg      HedgerConfig
	metrics  *metrics
	logger   kgo.Logger

	// hedgeBuffer batches per-wave per-agent groups across concurrent
	// ProduceSync calls heading to the same agent. Its flush hands each wave
	// straight to inner.ProduceSync (the DirectProducer chain), so hedge-origin
	// flushes never recurse into this Hedger.
	hedgeBuffer *ClusterBuffer[routedEncodedTopicPartitionRecords]
}

// NewHedger wraps inner with the orchestration described on Hedger.
func NewHedger(inner DirectProducer, tracker AgentStatsReader, strategy PartitionAssignmentStrategy, health HealthCheckConfig, cfg HedgerConfig, linger time.Duration, batchMaxBytes int32, m *metrics, logger kgo.Logger) *Hedger {
	if logger == nil {
		logger = nopLogger{}
	}
	// Start counters at zero so scrapes can capture the first increment.
	for state := primaryStateHealthy; state < primaryStateCount; state++ {
		for n := 0; n < cfg.MaxHedgeAgents; n++ {
			m.hedgeCandidateSet(state, n, cfg.MaxHedgeAgents)
		}
	}

	h := &Hedger{
		inner:    inner,
		tracker:  tracker,
		strategy: strategy,
		health:   health,
		cfg:      cfg,
		metrics:  m,
		logger:   logger,
	}
	h.hedgeBuffer = NewClusterBuffer[routedEncodedTopicPartitionRecords](bufferHedge, linger, batchMaxBytes, func(ctx context.Context, nodeID int32, parts []routedEncodedTopicPartitionRecords) ProduceResult {
		// Every hedge-buffer flush is one hedge wire request (possibly
		// covering multiple partitions). The companion primary counter is
		// incremented in ProduceSync.
		m.produceRequestsHedgeTotal.Inc()
		m.observeAttempt(attemptHedge, sumEncodedStats(parts))

		// DirectProducer takes unrouted partitions (the target Agent is specified
		// separately), so we strip the routing.
		return inner.ProduceSync(ctx, agentFromRouted(nodeID, parts), unrouteEncodedTopicPartitionRecords(parts))
	}, m, nil) // nil reg: the client's main buffer owns the buffered-producer gauges.
	return h
}

// Close releases the hedge buffer's resources, draining any pending hedge
// legs. Safe to call multiple times.
func (h *Hedger) Close() {
	h.hedgeBuffer.Close()
}

// ProduceSync resolves every partition to a terminal outcome and returns a
// ProduceResult whose response merges each partition's outcome.
func (h *Hedger) ProduceSync(ctx context.Context, primaryID int32, routedPartitions []routedEncodedTopicPartitionRecords) ProduceResult {
	if len(routedPartitions) == 0 {
		// Nothing to do is trivially successful. A bare ProduceResult{} would
		// instead read as the empty/error sentinel via succeeded()/error().
		return ProduceResult{resp: &kmsg.ProduceResponse{}}
	}

	// All routed partitions in one call must share primaryID — the buffer
	// bins by destination nodeID. A mismatch is a routing bug: fail before
	// dispatching or consuming a probe, and keep it out of the attempt
	// histogram since no attempt ran.
	for _, p := range routedPartitions {
		if p.nodeID != primaryID {
			h.metrics.produceRequestsFailed[produceFailureReasonInternalError].Inc()
			return ProduceResult{err: fmt.Errorf("hedger: partition %s/%d routed to nodeID=%d but primaryID=%d", p.topic, p.partition, p.nodeID, primaryID)}
		}
	}

	decision := h.shouldHedge(time.Now(), primaryID, routedPartitions)

	// observeAttempts records the attempt depth of a resolved produce call,
	// split by outcome: 1 = resolved on the primary, N = resolved after N-1
	// hedge waves.
	observeAttempts := func(result ProduceResult, attempts int, stop produceStop) {
		if result.succeeded() {
			h.metrics.produceRequestsAttemptsSuccess.Observe(float64(attempts))
			return
		}
		h.metrics.produceRequestsAttemptsFailure.Observe(float64(attempts))
		if stop == produceStopNone {
			stop = produceStopInternal
		}
		h.observeProduceFailure(stop)
	}

	// The rest of the Hedger works with unrouted partitions, because it will be
	// responsible to route partitions to other candidate agents during hedging
	// and retries.
	partitions := unrouteEncodedTopicPartitionRecords(routedPartitions)

	// workCtx scopes both the primary and any hedge waves to this single
	// ProduceSync call. Canceling it (fallback wins, or function returns)
	// unwinds in-flight attempts at the next ctx check instead of letting
	// them run out their per-attempt deadline.
	workCtx, cancelWorkCtx := context.WithCancel(ctx)
	defer cancelWorkCtx()

	// Validate the primary response before publishing it. The buffered slot
	// guarantees the goroutine doesn't block on send when ProduceSync has
	// already moved on to the fallback path.
	primaryCh := make(chan ProduceResult, 1)
	go func() {
		h.metrics.produceRequestsPrimaryTotal.Inc()
		h.metrics.observeAttempt(attemptPrimary, sumEncodedStats(routedPartitions))
		primaryCh <- h.withCoverageCheck(h.inner.ProduceSync(workCtx, agentFromRouted(primaryID, routedPartitions), partitions), primaryID, partitions)
	}()

	candidates := newHedgerCandidates(h.strategy, h.cfg.MaxHedgeAgents)

	// raceWithPrimary starts the fallback cascade alongside the still-in-flight
	// primary and returns whichever produces a usable outcome first. Shared by
	// the delay==0 fast path and the timer.C branch below, so a future edit to
	// this behavior can't land in only one of them.
	raceWithPrimary := func(trigger hedgeTrigger) ProduceResult {
		hedged := h.runHedgingAttemptsAndRaceWithPrimary(workCtx, primaryID, partitions, candidates, primaryCh, trigger)
		observeAttempts(hedged.result, hedged.attempts, hedged.stop)
		return hedged.result
	}

	if decision.eligible {
		// NewTimer(0) is already fired, so a select against a ready
		// primaryCh is a coin flip. Skip the timer and always start
		// the fallback race; either leg can still win.
		if decision.delay == 0 {
			return raceWithPrimary(decision.trigger())
		}

		timer := time.NewTimer(decision.delay)
		defer timer.Stop()

		select {
		case primaryResult := <-primaryCh:
			if primaryResult.succeeded() {
				observeAttempts(primaryResult, 1, produceStopNone)
				return primaryResult
			}

			hedged := h.runHedgingAttempts(workCtx, primaryID, partitions, candidates, hedgeTriggerPrimaryFailure)
			result := selectProduceResult(primaryResult, hedged.result)
			if hedged.result.succeeded() {
				h.observeHedgeWin(hedgeTriggerPrimaryFailure)
			}
			observeAttempts(result, hedged.attempts, finalStop(workCtx, primaryResult, result, hedged.stop))
			return result
		case <-timer.C:
			return raceWithPrimary(hedgeTriggerLatency)
		}
	}

	// No proactive race — wait for the primary synchronously. A primary
	// failure still runs the fallback cascade.
	primaryResult := <-primaryCh
	if primaryResult.succeeded() {
		observeAttempts(primaryResult, 1, produceStopNone)
		return primaryResult
	}

	hedged := h.runHedgingAttempts(workCtx, primaryID, partitions, candidates, hedgeTriggerPrimaryFailure)
	result := selectProduceResult(primaryResult, hedged.result)
	if hedged.result.succeeded() {
		h.observeHedgeWin(hedgeTriggerPrimaryFailure)
	}
	observeAttempts(result, hedged.attempts, finalStop(workCtx, primaryResult, result, hedged.stop))
	return result
}

// observeHedgeWin counts a cascade whose result was the one returned. It runs
// in the owning invocation, after the winner is chosen, because a fallback that
// finishes successfully can still lose the race to the primary.
func (h *Hedger) observeHedgeWin(trigger hedgeTrigger) {
	h.metrics.hedgeWinsTotal.Inc()
	h.metrics.hedgeTriggerWins[trigger].Inc()
}

func (h *Hedger) observeProduceFailure(stop produceStop) {
	var reason produceFailureReason
	switch stop {
	case produceStopNone, produceStopCanceled:
		return
	case produceStopNoAlternate:
		reason = produceFailureReasonNoAlternate
	case produceStopListDrained:
		reason = produceFailureReasonListDrained
	case produceStopBudgetCap:
		reason = produceFailureReasonBudgetCap
	case produceStopTerminalError:
		reason = produceFailureReasonTerminalError
	case produceStopWriteTimeout:
		reason = produceFailureReasonWriteTimeout
	default:
		reason = produceFailureReasonInternalError
	}
	h.metrics.produceRequestsFailed[reason].Inc()
}

// classifyProduceStop picks why a cascade ended. A terminal broker or unknown
// error wins over a context that expires afterward, explicit cancellation is
// not a failure reason, and an expired deadline outranks candidate
// exhaustion.
func classifyProduceStop(terminal bool, terminalErr, ctxErr error, exhaustion produceStop) produceStop {
	if terminal && !errors.Is(terminalErr, context.Canceled) {
		return produceStopTerminalError
	}
	if ctxErr != nil && errors.Is(ctxErr, context.Canceled) {
		return produceStopCanceled
	}
	if ctxErr != nil && errors.Is(ctxErr, context.DeadlineExceeded) {
		return produceStopWriteTimeout
	}
	if exhaustion.exhausted() {
		return exhaustion
	}
	if terminal {
		return produceStopTerminalError
	}
	return produceStopNone
}

// finalStop settles why a failed produce stopped once the primary's result is
// known. The cascade only sees its own attempts, so a terminal primary error
// that no other agent could work around is the cause even when the cascade
// stopped as exhausted or, with the work context already done, as a write
// timeout. A work context that ended while the primary was still running is
// also the cause of an exhausted stop. Other stops are already settled; a
// canceled stop remains omitted.
func finalStop(workCtx context.Context, primary, result ProduceResult, stop produceStop) produceStop {
	if (!stop.exhausted() && stop != produceStopWriteTimeout) || result.succeeded() {
		return stop
	}
	if err := primary.error(); err != nil && !errors.Is(err, context.Canceled) && !getProduceResultErr(err).retriable {
		return produceStopTerminalError
	}
	if stop == produceStopWriteTimeout {
		return stop
	}
	switch err := ctxStopErr(workCtx); {
	case errors.Is(err, context.DeadlineExceeded):
		return produceStopWriteTimeout
	case errors.Is(err, context.Canceled):
		return produceStopCanceled
	}
	return stop
}

// ctxStopErr is ctx.Err(), except that a deadline already reached counts even
// if its timer has not fired yet. The write timeout and the per-attempt deadline
// are equal by default, so a timed-out attempt can return just before the work
// context reports its own expiry.
func ctxStopErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

func (h *Hedger) withCoverageCheck(res ProduceResult, nodeID int32, requested []encodedTopicPartitionRecords) ProduceResult {
	if res.err != nil {
		return res
	}
	if missing, ok := firstMissingProducePartition(res.resp, requested); ok {
		// A successful retry would otherwise hide the incomplete response.
		log(h.logger, kgo.LogLevelWarn, "warpstream produce response omits requested partitions",
			"node_id", nodeID, "first_missing_topic", missing.topic, "first_missing_partition", missing.partition)
		res.err = errIncompleteProduceResponse
	}
	return res
}

// runHedgingAttemptsAndRaceWithPrimary races the hedge fallback against
// the in-flight primary; the first to produce a usable outcome wins.
// workCtx scopes both legs and is cancelled by the caller's deferred
// cancel as soon as this function returns, which unwinds the losing leg.
// The reported attempts is the depth of the winning leg: 1 when the
// primary wins, the fallback's own depth when the fallback wins.
// If both legs fail, the fallback's attempt depth is reported.
func (h *Hedger) runHedgingAttemptsAndRaceWithPrimary(workCtx context.Context, primaryID int32, partitions []encodedTopicPartitionRecords, candidates *hedgerCandidates, primaryCh <-chan ProduceResult, trigger hedgeTrigger) hedgerProduceResult {
	fallbackCh := make(chan hedgerProduceResult, 1)
	go func() {
		fallbackCh <- h.runHedgingAttempts(workCtx, primaryID, partitions, candidates, trigger)
	}()

	// Either side's "wait for the other" branch is bounded: both legs
	// ultimately call KafkaDirectProducer.ProduceSync, which wraps its
	// Broker.Request in a per-attempt deadline (ProduceRequestTimeout +
	// overhead), so primaryCh and fallbackCh always fire in finite time.
	select {
	case primaryResult := <-primaryCh:
		if primaryResult.succeeded() {
			// We don't wait for the fallback goroutine here — fallbackCh
			// is buffered (1) so the goroutine self-drains and exits on
			// its next ctx check after the caller's defer cancels workCtx.
			return hedgerProduceResult{result: primaryResult, attempts: 1}
		}
		// Primary failed; the fallback's view supersedes primary's
		// (per-partition errors are equivalent or richer there).
		fb := <-fallbackCh
		if fb.result.succeeded() {
			h.observeHedgeWin(trigger)
		}
		result := selectProduceResult(primaryResult, fb.result)
		return hedgerProduceResult{
			result:   result,
			attempts: fb.attempts,
			stop:     finalStop(workCtx, primaryResult, result, fb.stop),
		}
	case fb := <-fallbackCh:
		if fb.result.succeeded() {
			h.observeHedgeWin(trigger)
			return fb
		}
		// Fallback failed (e.g. exhausted candidates) — the primary may
		// still produce a usable outcome, so let it finish. If the primary
		// then succeeds it won on its single attempt (depth 1). If both legs
		// fail, report the fallback's full attempt depth.
		primaryResult := <-primaryCh
		attempts := fb.attempts
		if primaryResult.succeeded() {
			attempts = 1
		}
		result := selectProduceResult(primaryResult, fb.result)
		return hedgerProduceResult{result: result, attempts: attempts, stop: finalStop(workCtx, primaryResult, result, fb.stop)}
	}
}

// observeCandidates counts each cascade by its shortest fallback list,
// capped at MaxHedgeAgents-1 because the primary uses one attempt.
// Cached lists keep the metric and retries consistent.
func (h *Hedger) observeCandidates(trigger hedgeTrigger, primaryID int32, partitions []encodedTopicPartitionRecords, candidates *hedgerCandidates) {
	if len(partitions) == 0 {
		return
	}
	fewest := math.MaxInt
	seen := make(map[int32]struct{})
	for _, p := range partitions {
		clear(seen)
		for _, c := range candidates.fetch(topicPartition{topic: p.topic, partition: p.partition}) {
			if c.NodeID != primaryID {
				seen[c.NodeID] = struct{}{}
			}
		}
		fewest = min(fewest, len(seen))
	}
	state := primaryStateHealthy
	if trigger == hedgeTriggerDemotedProbe {
		state = primaryStateDemoted
	}
	h.metrics.hedgeCandidateSet(state, min(fewest, h.cfg.MaxHedgeAgents-1), h.cfg.MaxHedgeAgents).Inc()
}

// runHedgingAttempts runs the per-partition retry loop across other
// agents, returning when every partition is resolved, has exhausted
// MaxHedgeAgents, or ctx is canceled. The reported attempts is the total
// attempt depth: 1 (the primary, which this function models as the first
// tried agent) plus one per hedge wave dispatched.
func (h *Hedger) runHedgingAttempts(workCtx context.Context, primaryID int32, partitions []encodedTopicPartitionRecords, candidates *hedgerCandidates, trigger hedgeTrigger) (out hedgerProduceResult) {
	h.metrics.hedgeAttemptsTotal.Inc()
	h.metrics.hedgeTriggers[trigger].Inc()

	acc, err := newProduceResultAccumulator(partitions)
	if err != nil {
		// Duplicate (topic, partition) in the input — caller (the
		// cluster buffer) violated its bin-by-partition invariant.
		// Surface so the bug isn't silenced.
		out.result = ProduceResult{err: err}
		out.stop = produceStopInternal
		return out
	}

	// tried lives outside the accumulator: it's strategy/retry concern,
	// not response-merging concern. Pre-seed with primaryID so the
	// fallback never picks the agent that already failed.
	tried := make(map[topicPartition][]int32, len(partitions))
	for _, p := range partitions {
		tried[topicPartition{topic: p.topic, partition: p.partition}] = []int32{primaryID}
	}

	// The primary is attempt 1; each dispatched hedge wave adds one. A wave
	// that bails before dispatching (candidates exhausted) must not count.
	out.attempts = 1
	h.observeCandidates(trigger, primaryID, partitions, candidates)
	exhaustion := produceStopNone
	for workCtx.Err() == nil {
		dispatched, canRetry, waveExhaustion := h.runHedgingAttempt(workCtx, acc, tried, candidates)
		if dispatched {
			out.attempts++
		}
		if !canRetry {
			exhaustion = waveExhaustion
			break
		}
	}

	// If the caller's ctx was canceled mid-loop, surface that directly:
	// the work was preempted, not exhausted. We still want the merged
	// per-partition state, so we keep acc.result()'s resp. The stop is
	// classified from the accumulator and the context separately so a
	// deadline that expires after an abort doesn't hide the abort's cause.
	out.result = acc.result()
	ctxErr := workCtx.Err()
	if ctxErr != nil {
		out.result.err = ctxErr
	}
	terminal, terminalErr := acc.terminalErr()
	out.stop = classifyProduceStop(terminal, terminalErr, ctxStopErr(workCtx), exhaustion)
	return out
}

// runHedgingAttempt runs one wave of the per-partition retry loop, fanning
// out per agent. dispatched reports whether this wave actually issued any
// produce requests (false when it bailed before dispatching: nothing
// pending or a partition exhausted its candidates). canRetry reports
// whether the caller should iterate again — false when no further work
// would change the outcome (every partition resolved, accumulator aborted,
// a partition exhausted candidates, or ctx canceled mid-wave). exhaustion is
// set only for the candidate-budget stop.
func (h *Hedger) runHedgingAttempt(workCtx context.Context, acc *produceResultAccumulator, tried map[topicPartition][]int32, candidates *hedgerCandidates) (dispatched, canRetry bool, exhaustion produceStop) {
	pending := acc.remaining()
	if len(pending) == 0 {
		return false, false, produceStopNone
	}

	// Pick the next candidate per partition; group by chosen agent.
	// If any partition has exhausted its candidates we stop the whole
	// loop: the batch can never produce every partition successfully, so
	// further waves on the remaining partitions waste effort. Pending
	// partitions will surface as per-partition errors in result().
	groups := map[int32][]encodedTopicPartitionRecords{}
	for _, p := range pending {
		tp := topicPartition{topic: p.topic, partition: p.partition}

		// Hard cap on distinct agents tried per partition. The candidate
		// list is memoized per (topic, partition) for the call, so it's
		// stable across waves; this is a defensive bound guaranteeing loop
		// termination even if a strategy returns more entries (or
		// duplicates) than MaxHedgeAgents.
		if len(tried[tp]) >= h.cfg.MaxHedgeAgents {
			return false, false, produceStopBudgetCap
		}

		var (
			next  int32
			found bool
		)
		for _, c := range candidates.fetch(tp) {
			if !slices.Contains(tried[tp], c.NodeID) {
				next = c.NodeID
				found = true
				break
			}
		}

		// We exhausted all candidates for this partition. We give up.
		if !found {
			if len(tried[tp]) == 1 {
				return false, false, produceStopNoAlternate
			}
			return false, false, produceStopListDrained
		}

		tried[tp] = append(tried[tp], next)
		groups[next] = append(groups[next], p)
	}

	// Wave-local workCtx so we can short-circuit the wait the moment the
	// batch is fully resolved (or aborted). Cancellation flows through the hedge
	// buffer's ctx-watch, making slow agents fire their legDone with ctx.Err()
	// instead of blocking us on their actual flush.
	attemptCtx, cancel := context.WithCancel(workCtx)
	defer cancel()

	// The hedge buffer is async: submit every group, then collect outcomes on a
	// shared channel. One slot per group. multiAddNoOverflowSplit keeps a group in
	// one physical request, so whichever entry reports first carries the whole
	// group's response and sync.Once publishes it once. The buffered capacity
	// ensures a late legDone (e.g. fired after we returned because the
	// batch resolved early) never blocks the deliverer.
	results := make(chan scopedProduceResult, len(groups))
	for agent, parts := range groups {
		own := make(map[topicPartition]struct{}, len(parts))
		for _, p := range parts {
			own[topicPartition{topic: p.topic, partition: p.partition}] = struct{}{}
		}
		var once sync.Once
		legDone := func(res ProduceResult) {
			once.Do(func() { results <- scopeProduceResultToPartitions(res, own) })
		}
		h.hedgeBuffer.multiAddNoOverflowSplit(attemptCtx, newMultiRoutedEncodedTopicPartitionRecords(parts, agent, legDone))
	}

	for remaining := len(groups); remaining > 0; remaining-- {
		select {
		case res := <-results:
			acc.accumulate(res)
			if acc.done() {
				// Either every partition resolved or a non-retriable
				// err aborted the batch — either way, no further wave
				// would change the outcome.
				return true, false, produceStopNone
			}
		case <-attemptCtx.Done():
			return true, false, produceStopNone
		}
	}
	return true, true, produceStopNone
}

// shouldHedge returns the hedge decision for primaryID, reading the cause from
// the routing-time AgentState instead of re-querying Candidates.
func (h *Hedger) shouldHedge(now time.Time, primaryID int32, partitions []routedEncodedTopicPartitionRecords) hedgeDecision {
	// Probe routing: trust the routing-time nodeState. Re-querying the
	// strategy would consume another probe slot through the Demoter.
	for _, p := range partitions {
		if p.nodeID == primaryID && p.nodeState == AgentStateDemoted {
			return hedgeDecision{eligible: true, cause: hedgeCauseDemotedProbe}
		}
	}

	primary, ok := h.tracker.AgentStats(now, primaryID)
	if !ok {
		h.metrics.hedgeAttemptsSuppressedTotal.WithLabelValues(hedgeSuppressedNoAgentStats).Inc()
		return hedgeDecision{}
	}

	clusterStats, hasClusterStats := h.tracker.ClusterStats(now, h.health.SlowMultiplier, h.health.FaultyThreshold)
	if !hasClusterStats {
		h.metrics.hedgeAttemptsSuppressedTotal.WithLabelValues(hedgeSuppressedNoClusterStats).Inc()
		return hedgeDecision{}
	}

	// Apply a scale-aware floor of 1/N to each fraction gate so a single
	// bad agent never trips suppression, regardless of cluster size. This
	// matters most in small clusters: with N=2 a single faulty agent gives
	// FaultyFraction=0.5, which would trip any reasonable configured
	// MaxFaultyFraction even though hedging to the only healthy agent is
	// exactly what we want. At large N the configured fraction dominates
	// (1/N is tiny) so this is a no-op in production-sized clusters.
	if clusterStats.SlowFraction > maxFractionFloor(h.health.MaxSlowFraction, clusterStats.SlowContributorsCount) {
		h.metrics.hedgeAttemptsSuppressedTotal.WithLabelValues(hedgeSuppressedSlowFraction).Inc()
		return hedgeDecision{}
	}
	if clusterStats.FaultyFraction > maxFractionFloor(h.health.MaxFaultyFraction, clusterStats.FaultyContributorsCount) {
		h.metrics.hedgeAttemptsSuppressedTotal.WithLabelValues(hedgeSuppressedFaultyFraction).Inc()
		return hedgeDecision{}
	}

	primarySlow := primary.Latency > clusterStats.SlowThreshold
	// Suppress error-rate noise on low-volume agents: with N requests the
	// smallest non-zero rate is 1/N, so a single error trips any threshold
	// finer than that. Require N >= ceil(1/FaultyThreshold) before the
	// faulty signal is trustworthy.
	primaryFaulty := primary.RequestCount >= errorRateMinRequests(clusterStats) && primary.ErrorRate > clusterStats.FaultyThreshold

	baseline := clusterStats.BaselineLatency
	if !primarySlow && !primaryFaulty {
		// Healthy primary: hedge anyway but with a longer delay so we don't
		// stampede the cluster. SlowMultiplier represents "how much above
		// baseline counts as slow", so it's the natural ceiling — at that
		// point the primary would have been classified as slow anyway.
		baseline = time.Duration(float64(baseline) * h.health.SlowMultiplier)
	}

	return hedgeDecision{
		delay:    max(baseline, h.cfg.MinHedgeDelay),
		eligible: true,
		cause:    hedgeCauseLatency,
	}
}

// hedgerProduceResult bundles a hedge cascade's result with its attempt
// depth (1 = resolved on the primary, N = resolved after N-1 hedge waves).
// It is the common return of the hedging functions and the payload the
// racing variant collects its fallback leg on.
type hedgerProduceResult struct {
	result   ProduceResult
	attempts int
	// stop is this cascade's own cause. It can be set even when the merged
	// result succeeds through the primary, so read it only for a failed result.
	stop produceStop
}

// hedgerCandidates memoizes strategy.Candidates() per (topic, partition)
// for the duration of one Hedger.ProduceSync, so every wave sees the same
// list. Re-querying would re-consume a Demoter probe slot or surface a
// different set across waves. Not safe for concurrent use.
type hedgerCandidates struct {
	strategy       PartitionAssignmentStrategy
	maxHedgeAgents int
	cache          map[topicPartition][]Agent
}

func newHedgerCandidates(s PartitionAssignmentStrategy, maxHedgeAgents int) *hedgerCandidates {
	return &hedgerCandidates{
		strategy:       s,
		maxHedgeAgents: maxHedgeAgents,
		cache:          map[topicPartition][]Agent{},
	}
}

func (h *hedgerCandidates) fetch(tp topicPartition) []Agent {
	if cached, ok := h.cache[tp]; ok {
		return cached
	}
	list := h.strategy.Candidates(tp.topic, tp.partition, h.maxHedgeAgents)
	h.cache[tp] = list
	return list
}

// maxFractionFloor returns max(configured, 1/contributors) so a single bad
// agent never trips a fraction-based suppression gate. Returns configured
// alone when contributors <= 0 (no signal to scale against).
func maxFractionFloor(configured float64, contributors int64) float64 {
	if contributors <= 0 {
		return configured
	}
	return max(configured, 1.0/float64(contributors))
}
