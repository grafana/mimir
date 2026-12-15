package wgo

import (
	"regexp"
	"runtime/debug"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/plugin/kprom"
)

// metrics holds the Prometheus metrics for this client's produce/hedge path.
//
// Metrics fall into two groups, distinguished by how they're registered:
//   - Warpstream-specific metrics (hedging, demotion, direct/attempt
//     accounting, client-boundary record counters) describe behaviour with no
//     franz-go counterpart. They are registered under the "warpstream_" prefix.
//   - Producer-state metrics (produceWire*) use franz-go/kprom-compatible names
//     with no prefix, so this client is a drop-in replacement for a franz-go
//     producer. They're tracked here because this client bypasses franz-go's
//     producer state machine (see the kprom hook wired in newKgoClient).
type metrics struct {
	hedgeAttemptsTotal           prometheus.Counter
	hedgeWinsTotal               prometheus.Counter
	hedgeAttemptsSuppressedTotal *prometheus.CounterVec
	hedgeTriggers                [hedgeTriggerCount]prometheus.Counter
	hedgeTriggerWins             [hedgeTriggerCount]prometheus.Counter
	hedgeCandidateSets           *prometheus.CounterVec
	produceRequestsFailed        [produceFailureReasonCount]prometheus.Counter
	agentpoolAgentsChanged       [agentpoolChurnCount]prometheus.Counter

	// Per-flush buffer metrics, indexed by buffer kind and flush reason. Every
	// nonempty AgentBuffer flush updates all three once.
	bufferFlushes             [bufferKindCount][flushReasonCount]prometheus.Counter
	bufferFlushEstimatedBytes [bufferKindCount][flushReasonCount]prometheus.Observer
	bufferFlushRecords        [bufferKindCount][flushReasonCount]prometheus.Observer
	bufferMaxBytes            prometheus.Gauge

	// flushesInFlightCount backs flushesInFlight's observations; not itself exported.
	// A histogram, not a gauge, so a scrape can't miss a spike between polls.
	flushesInFlightCount atomic.Int64
	flushesInFlight      prometheus.Histogram

	produceDirectRequestsTotal         *prometheus.CounterVec
	produceDirectRequestsFailedTotal   *prometheus.CounterVec
	produceRequestsAttemptsSuccess     prometheus.Observer
	produceRequestsAttemptsFailure     prometheus.Observer
	produceDirectRequestLatencySuccess prometheus.Observer
	// produceDirectRequestLatencyFailure is keyed by failure reason; success
	// latency carries no reason label (see produceDirectRequestLatencySuccess).
	produceDirectRequestLatencyFailure prometheus.ObserverVec

	produceRequestsPrimaryTotal prometheus.Counter
	produceRequestsHedgeTotal   prometheus.Counter

	produceAttemptRecords [attemptRoleCount]prometheus.Counter
	produceAttemptBytes   [attemptRoleCount]prometheus.Counter

	produceRecordsTotal         prometheus.Counter
	produceRecordsFailedTotal   prometheus.Counter
	produceRecordsRejectedTotal *prometheus.CounterVec

	partitionRoutes [routeSourceCount]prometheus.Counter
	routingMisses   [routingMissCount]prometheus.Counter

	agentPoolExcludedLeaders    prometheus.Gauge
	agentPoolAgentsUnique       prometheus.Gauge
	agentPoolAgentsShared       prometheus.Gauge
	metadataRefreshResultsTotal *prometheus.CounterVec

	clusterStatsAvailable     prometheus.Gauge
	clusterSlowFraction       prometheus.Gauge
	clusterSlowContributors   prometheus.Gauge
	clusterFaultyFraction     prometheus.Gauge
	clusterFaultyContributors prometheus.Gauge

	// Producer-state metrics under franz-go/kprom-compatible names.
	produceWireRecordsTotal         prometheus.Counter
	produceWireBatchesTotal         prometheus.Counter
	produceWireBytesTotal           prometheus.Counter
	produceWireCompressedBytesTotal prometheus.Counter
}

// hedge suppression reasons recorded on hedgeAttemptsSuppressedTotal. These
// match the early-return paths in Hedger.shouldHedge.
const (
	hedgeSuppressedNoAgentStats   = "no_agent_stats"
	hedgeSuppressedNoClusterStats = "no_cluster_stats"
	hedgeSuppressedSlowFraction   = "slow_fraction_exceeded"
	hedgeSuppressedFaultyFraction = "faulty_fraction_exceeded"
)

// produce rejection reasons recorded on produceRecordsRejectedTotal. These are
// terminal failures the client returns before any wire dispatch.
const (
	produceRejectedRecordTooLarge  = "record_too_large"
	produceRejectedNoAgentAssigned = "no_agent_assigned"
)

// routeSource is how the strategy chose the primary agent for a routed record.
type routeSource int8

const (
	routeSourceLeader routeSource = iota
	routeSourceStandIn
	routeSourceCount
)

// primaryState is the routing-time state of a cascade's primary.
type primaryState int8

const (
	primaryStateHealthy primaryState = iota
	primaryStateDemoted
	primaryStateCount
)

const (
	primaryStateLabelHealthy = "healthy"
	primaryStateLabelDemoted = "demoted"
)

const (
	routeSourceLabelLeader  = "leader"
	routeSourceLabelStandIn = "stand_in"
)

// routingMissReason is why an initial route found no agent.
type routingMissReason int8

// The zero value is other, so an unset miss is not counted as an empty pool.
const (
	routingMissOther routingMissReason = iota
	routingMissEmptyPool
	routingMissUnknownTopic
	routingMissNoLeader
	routingMissPartitionOutOfRange
	routingMissCount
)

const (
	routingMissLabelEmptyPool           = "empty_pool"
	routingMissLabelUnknownTopic        = "unknown_topic"
	routingMissLabelNoLeader            = "no_leader"
	routingMissLabelPartitionOutOfRange = "partition_out_of_range"
	routingMissLabelOther               = "other"
)

// routeSource reports the counter an accepted route belongs to. A strategy that
// cannot classify its answer is not counted.
func (o routeOutcome) routeSource() (routeSource, bool) {
	switch o {
	case routeLeader:
		return routeSourceLeader, true
	case routeStandIn:
		return routeSourceStandIn, true
	}
	return 0, false
}

// missReason is the reason a lookup that returned no agent is counted under.
func (o routeOutcome) missReason() routingMissReason {
	switch o {
	case routeMissEmptyPool:
		return routingMissEmptyPool
	case routeMissUnknownTopic:
		return routingMissUnknownTopic
	case routeMissNoLeader:
		return routingMissNoLeader
	case routeMissOutOfRange:
		return routingMissPartitionOutOfRange
	}
	return routingMissOther
}

const (
	agentStateHealthy = "healthy"
	agentStateDemoted = "demoted"
)

// metadataRefreshTrigger is why a live AgentPool Metadata refresh ran. Its
// string value is the "trigger" label on metadataRefreshResultsTotal.
type metadataRefreshTrigger string

const (
	metadataRefreshTriggerPeriodic metadataRefreshTrigger = "periodic"
	metadataRefreshTriggerOnDemand metadataRefreshTrigger = "on_demand"
)

const (
	metadataRefreshResultMembershipChanged = "membership_changed"
	metadataRefreshResultUnchanged         = "unchanged"
	metadataRefreshResultFailed            = "failed"
)

// attemptRole is which side of the hedge a Produce attempt is on.
type attemptRole int8

const (
	attemptPrimary attemptRole = iota
	attemptHedge
	attemptRoleCount
)

const (
	attemptLabelPrimary = "primary"
	attemptLabelHedge   = "hedge"
)

// bufferKind is which AgentBuffer population a flush belongs to.
type bufferKind int8

const (
	bufferPrimary bufferKind = iota
	bufferHedge
	bufferKindCount
)

const (
	bufferKindLabelPrimary = "primary"
	bufferKindLabelHedge   = "hedge"
)

// flushReason is what caused an AgentBuffer to flush.
type flushReason int8

const (
	flushReasonTimeBudgetExceeded flushReason = iota
	flushReasonSizeBudgetExceeded
	flushReasonBufferClosed
	flushReasonCount
)

const (
	flushReasonLabelTimeBudgetExceeded = "time_budget_exceeded"
	flushReasonLabelSizeBudgetExceeded = "size_budget_exceeded"
	flushReasonLabelBufferClosed       = "buffer_closed"
)

var (
	bufferKindLabels = [bufferKindCount]string{
		bufferPrimary: bufferKindLabelPrimary,
		bufferHedge:   bufferKindLabelHedge,
	}
	flushReasonLabels = [flushReasonCount]string{
		flushReasonTimeBudgetExceeded: flushReasonLabelTimeBudgetExceeded,
		flushReasonSizeBudgetExceeded: flushReasonLabelSizeBudgetExceeded,
		flushReasonBufferClosed:       flushReasonLabelBufferClosed,
	}
)

// produceFailureReason is why a Hedger produce failed. One increment is one
// failed invocation, not a record, partition or wire attempt.
type produceFailureReason int8

const (
	produceFailureReasonNoAlternate produceFailureReason = iota
	produceFailureReasonListDrained
	produceFailureReasonBudgetCap
	produceFailureReasonTerminalError
	produceFailureReasonWriteTimeout
	produceFailureReasonInternalError
	produceFailureReasonCount
)

const (
	produceFailureReasonLabelNoAlternate   = "candidates_exhausted_no_alternate"
	produceFailureReasonLabelListDrained   = "candidates_exhausted_list_drained"
	produceFailureReasonLabelBudgetCap     = "candidates_exhausted_budget_cap"
	produceFailureReasonLabelTerminalError = "terminal_error"
	produceFailureReasonLabelWriteTimeout  = "write_timeout"
	produceFailureReasonLabelInternalError = "internal_error"
)

type agentpoolChurnDirection int8

const (
	agentpoolChurnAdded agentpoolChurnDirection = iota
	agentpoolChurnRemoved
	agentpoolChurnCount
)

const (
	agentpoolChurnLabelAdded   = "added"
	agentpoolChurnLabelRemoved = "removed"
)

const (
	agentAddressLabelUnique = "unique"
	agentAddressLabelShared = "shared"
)

func agentStateLabel(state AgentState) string {
	if state == AgentStateDemoted {
		return agentStateDemoted
	}
	return agentStateHealthy
}

const (
	warpstreamGoModulePath = "github.com/grafana/warpstream-go"
	franzGoModulePath      = "github.com/twmb/franz-go"
)

// reModuleVersion matches a well-formed Go module version or pseudo-version,
// same as franz-go's own reVersion in config.go.
var reModuleVersion = regexp.MustCompile(`^[a-zA-Z0-9](?:[a-zA-Z0-9.-]*[a-zA-Z0-9])?$`)

// clientBuildInfo mirrors franz-go's own version-format check, but also
// prefers dep.Replace so a replace directive reports the version actually
// running, not the pre-replace requirement.
func clientBuildInfo() (version, franzGoVersion string) {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown", "unknown"
	}
	return buildInfoVersions(info)
}

func buildInfoVersions(info *debug.BuildInfo) (version, franzGoVersion string) {
	version, franzGoVersion = "unknown", "unknown"

	// Only set when warpstream-go is the main module (e.g. its own tests);
	// otherwise it's a dependency and picked up from Deps below.
	if info.Main.Path == warpstreamGoModulePath {
		version = info.Main.Version
	}

	for _, dep := range info.Deps {
		v := dep.Version
		if dep.Replace != nil {
			v = dep.Replace.Version
		}
		if !reModuleVersion.MatchString(v) {
			continue
		}
		switch dep.Path {
		case warpstreamGoModulePath:
			version = v
		case franzGoModulePath:
			franzGoVersion = v
		}
	}

	return version, franzGoVersion
}

func newMetrics(reg prometheus.Registerer) *metrics {
	// On failures the latency carries a "reason" label; on success the
	// reason is left empty, which Prometheus treats as the label being
	// absent for the success series.
	produceDirectRequestLatency := promauto.With(reg).NewHistogramVec(prometheus.HistogramOpts{
		Name:                            "warpstream_produce_direct_request_latency_seconds",
		Help:                            "Latency of a single direct Produce request to a Warpstream agent, by outcome (and by failure reason when the outcome is a failure). Each retry counts as a separate request.",
		NativeHistogramBucketFactor:     1.1,
		NativeHistogramMaxBucketNumber:  100,
		NativeHistogramMinResetDuration: time.Hour,
		Buckets:                         prometheus.DefBuckets,
	}, []string{"outcome", "reason"})

	produceRequestAttempts := promauto.With(reg).NewHistogramVec(prometheus.HistogramOpts{
		Name:                            "warpstream_produce_requests_attempts",
		Help:                            "Number of Produce attempts a request took (1 = resolved on the primary, N = resolved after N-1 hedge waves), by outcome. A failed request reports 1 plus the hedge waves dispatched.",
		NativeHistogramBucketFactor:     1.1,
		NativeHistogramMaxBucketNumber:  100,
		NativeHistogramMinResetDuration: time.Hour,
	}, []string{"outcome"})

	partitionRoutes := promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "warpstream_partition_routes_total",
		Help: "Input records routed to an agent, by how the strategy chose it: leader (the partition's named leader is in the snapshot) or stand_in (the leader entry was missing for a known topic, so a live agent was picked). Counted once per record at the initial routing decision, not per hedge, retry or flush. A demoted leader replaced by the Demoter keeps the classification of the lookup. stand_in covers every missing leader entry, not only an excluded leader.",
	}, []string{"source"})

	routingMisses := promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "warpstream_routing_misses_total",
		Help: "Input records rejected because the initial lookup found no agent, by reason: empty_pool (no agents), unknown_topic (the topic is not in the snapshot, including a topic Metadata returned with an error), no_leader (WarpStream named no leader for the partition), partition_out_of_range (the partition does not exist), or other (no agent was found and no reason was set; not expected with the default strategy). Counted once per record, matching warpstream_produce_records_rejected_total{reason=\"no_agent_assigned\"}.",
	}, []string{"reason"})

	hedgeTriggers := promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "warpstream_produce_hedge_triggers_total",
		Help: "Why a logical fallback cascade started: latency (hedge timer, or a healthy primary whose computed delay is already zero), primary_failure (the primary failed before the race), or demoted_probe (the routing-time primary was demoted). One increment per cascade entry, including a cascade that dispatches no request. Not a wire request or a hedge wave.",
	}, []string{"trigger"})

	hedgeTriggerWins := promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "warpstream_produce_hedge_trigger_wins_total",
		Help: "Logical fallback cascades whose result won, by the trigger that started the cascade (latency, primary_failure, demoted_probe). Counted at the same point as warpstream_hedge_wins_total, so the series sum to it. Divide by warpstream_produce_hedge_triggers_total for the win rate of each trigger.",
	}, []string{"trigger"})

	hedgeCandidateSets := promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "warpstream_produce_hedge_candidates_total",
		Help: "Fallback cascades by primary state at routing (healthy or demoted), candidates (the fewest distinct fallback agents offered to any partition, capped at MaxHedgeAgents-1), and at_capacity (whether that count fills the retry budget). Counts once before any fallback wave, even if no wave is sent or the primary later succeeds. Measures available candidates, not attempts made.",
	}, []string{"primary", "candidates", "at_capacity"})

	produceAttemptRecords := promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "warpstream_produce_attempt_records_total",
		Help: "Records handed to the direct producer, by attempt role (primary, hedge). Counted at dispatch whether or not the attempt succeeds, including a losing leg that is canceled afterwards. This is attempted work, not records confirmed on the wire; compare with produce_records_total, which counts only acked requests.",
	}, []string{"attempt"})

	produceAttemptBytes := promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "warpstream_produce_attempt_bytes_total",
		Help: "Compressed record bytes handed to the direct producer, by attempt role (primary, hedge). Same boundary as warpstream_produce_attempt_records_total; compare with produce_compressed_bytes_total, which counts only acked requests.",
	}, []string{"attempt"})

	produceRequestsFailed := promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "warpstream_produce_requests_failed_total",
		Help: "Failed Hedger invocations by reason: candidates_exhausted_no_alternate (no fallback offered), candidates_exhausted_list_drained (all offered agents tried before reaching the budget), candidates_exhausted_budget_cap (MaxHedgeAgents agents tried), terminal_error (non-retriable error), write_timeout (work deadline expired), or internal_error (routing mismatch, duplicate partition, or unclassified failure). Terminal errors take precedence over deadlines, then exhaustion. Counts once per failed invocation, including routing errors; excludes success and caller cancellation.",
	}, []string{"reason"})

	agentpoolAgentsChanged := promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "warpstream_agentpool_agents_changed_total",
		Help: "NodeIDs added to or removed from the AgentPool on a successful live Metadata refresh, by direction. Constructor initialization is excluded. An address-only or leader-only change is not membership churn.",
	}, []string{"direction"})

	agentpoolAgents := promauto.With(reg).NewGaugeVec(prometheus.GaugeOpts{
		Name: "warpstream_agentpool_agents",
		Help: "Number of Agents (NodeIDs) in the last successful Metadata refresh, by agent_address: unique (no other NodeID advertises the same Host and Port) or shared (at least one other NodeID does). The sum is the total number of Agents. Agents on a shared address are not reachable individually, so routing and hedging to different NodeIDs may land on the same Agent. Both series are always exported. Set on every successful refresh, including the constructor refresh; a failed refresh keeps the previous values.",
	}, []string{"agent_address"})

	version, franzGoVersion := clientBuildInfo()
	promauto.With(reg).NewGauge(prometheus.GaugeOpts{
		Name:        "warpstream_client_build_info",
		Help:        "Build information about this client and the underlying franz-go client it wraps. Always 1.",
		ConstLabels: prometheus.Labels{"version": version, "franz_go_version": franzGoVersion},
	}).Set(1)

	bufferFlushes := promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "warpstream_produce_buffer_flushes_total",
		Help: "Total number of nonempty AgentBuffer flushes, by buffer (primary, hedge) and the reason for the flush: time_budget_exceeded (the linger timer fired), size_budget_exceeded (adding the next item or hedge group would exceed the batch budget so the pending items were flushed first, or a hedge group larger than the budget on its own was flushed at once) or buffer_closed (Close flushed what was pending). A flush counts once regardless of its outcome; a group larger than the budget that arrives behind pending items causes two flushes, both size_budget_exceeded.",
	}, []string{"buffer", "reason"})

	bufferFlushEstimatedBytes := promauto.With(reg).NewHistogramVec(prometheus.HistogramOpts{
		Name:                            "warpstream_produce_buffer_flush_estimated_bytes",
		Help:                            "Distribution of the estimated uncompressed size, in bytes, of each AgentBuffer flush, by buffer and flush reason. The value is the sum of the items' standalone batch estimates (including their batch headers) used for admission against the batch budget. It is not the compressed request size or the final merged encoding.",
		NativeHistogramBucketFactor:     1.1,
		NativeHistogramMaxBucketNumber:  100,
		NativeHistogramMinResetDuration: time.Hour,
	}, []string{"buffer", "reason"})

	bufferFlushRecords := promauto.With(reg).NewHistogramVec(prometheus.HistogramOpts{
		Name:                            "warpstream_produce_buffer_flush_records",
		Help:                            "Distribution of the number of records carried by each AgentBuffer flush, by buffer and flush reason. Records are counted individually, including every record inside an encoded hedge entry. Retried records are counted again.",
		NativeHistogramBucketFactor:     1.1,
		NativeHistogramMaxBucketNumber:  100,
		NativeHistogramMinResetDuration: time.Hour,
	}, []string{"buffer", "reason"})

	bufferMaxBytes := promauto.With(reg).NewGauge(prometheus.GaugeOpts{
		Name: "warpstream_produce_buffer_max_bytes",
		Help: "Configured uncompressed record-admission and batching budget in bytes; not a hard maximum on the final merged Produce request size.",
	})

	m := &metrics{
		bufferMaxBytes: bufferMaxBytes,
		partitionRoutes: [routeSourceCount]prometheus.Counter{
			routeSourceLeader:  partitionRoutes.WithLabelValues(routeSourceLabelLeader),
			routeSourceStandIn: partitionRoutes.WithLabelValues(routeSourceLabelStandIn),
		},
		routingMisses: [routingMissCount]prometheus.Counter{
			routingMissEmptyPool:           routingMisses.WithLabelValues(routingMissLabelEmptyPool),
			routingMissUnknownTopic:        routingMisses.WithLabelValues(routingMissLabelUnknownTopic),
			routingMissNoLeader:            routingMisses.WithLabelValues(routingMissLabelNoLeader),
			routingMissPartitionOutOfRange: routingMisses.WithLabelValues(routingMissLabelPartitionOutOfRange),
			routingMissOther:               routingMisses.WithLabelValues(routingMissLabelOther),
		},
		hedgeAttemptsTotal: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "warpstream_hedge_attempts_total",
			Help: "Total number of produce requests for which a fanout to per-partition secondaries was attempted. Includes both latency-triggered hedges (primary still in flight) and primary-failure retries.",
		}),
		hedgeWinsTotal: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "warpstream_hedge_wins_total",
			Help: "Total number of produce requests where the per-partition secondary fanout produced the winning response. Includes both races where the secondaries beat the primary and retries where the primary had already failed.",
		}),
		hedgeAttemptsSuppressedTotal: promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
			Name: "warpstream_hedge_attempts_suppressed_total",
			Help: "Total number of produce requests where hedging was suppressed.",
		}, []string{"reason"}),
		hedgeTriggers: [hedgeTriggerCount]prometheus.Counter{
			hedgeTriggerLatency:        hedgeTriggers.WithLabelValues(hedgeTriggerLabelLatency),
			hedgeTriggerPrimaryFailure: hedgeTriggers.WithLabelValues(hedgeTriggerLabelPrimaryFailure),
			hedgeTriggerDemotedProbe:   hedgeTriggers.WithLabelValues(hedgeTriggerLabelDemotedProbe),
		},
		produceAttemptRecords: [attemptRoleCount]prometheus.Counter{
			attemptPrimary: produceAttemptRecords.WithLabelValues(attemptLabelPrimary),
			attemptHedge:   produceAttemptRecords.WithLabelValues(attemptLabelHedge),
		},
		produceAttemptBytes: [attemptRoleCount]prometheus.Counter{
			attemptPrimary: produceAttemptBytes.WithLabelValues(attemptLabelPrimary),
			attemptHedge:   produceAttemptBytes.WithLabelValues(attemptLabelHedge),
		},
		hedgeCandidateSets: hedgeCandidateSets,
		hedgeTriggerWins: [hedgeTriggerCount]prometheus.Counter{
			hedgeTriggerLatency:        hedgeTriggerWins.WithLabelValues(hedgeTriggerLabelLatency),
			hedgeTriggerPrimaryFailure: hedgeTriggerWins.WithLabelValues(hedgeTriggerLabelPrimaryFailure),
			hedgeTriggerDemotedProbe:   hedgeTriggerWins.WithLabelValues(hedgeTriggerLabelDemotedProbe),
		},
		produceRequestsFailed: [produceFailureReasonCount]prometheus.Counter{
			produceFailureReasonNoAlternate:   produceRequestsFailed.WithLabelValues(produceFailureReasonLabelNoAlternate),
			produceFailureReasonListDrained:   produceRequestsFailed.WithLabelValues(produceFailureReasonLabelListDrained),
			produceFailureReasonBudgetCap:     produceRequestsFailed.WithLabelValues(produceFailureReasonLabelBudgetCap),
			produceFailureReasonTerminalError: produceRequestsFailed.WithLabelValues(produceFailureReasonLabelTerminalError),
			produceFailureReasonWriteTimeout:  produceRequestsFailed.WithLabelValues(produceFailureReasonLabelWriteTimeout),
			produceFailureReasonInternalError: produceRequestsFailed.WithLabelValues(produceFailureReasonLabelInternalError),
		},
		agentpoolAgentsChanged: [agentpoolChurnCount]prometheus.Counter{
			agentpoolChurnAdded:   agentpoolAgentsChanged.WithLabelValues(agentpoolChurnLabelAdded),
			agentpoolChurnRemoved: agentpoolAgentsChanged.WithLabelValues(agentpoolChurnLabelRemoved),
		},
		flushesInFlight: promauto.With(reg).NewHistogram(prometheus.HistogramOpts{
			Name:                            "warpstream_produce_flushes_in_flight",
			Help:                            "Distribution of concurrent in-flight AgentBuffer flushes (main and hedge), sampled at each flush start (including itself).",
			NativeHistogramBucketFactor:     1.1,
			NativeHistogramMaxBucketNumber:  100,
			NativeHistogramMinResetDuration: time.Hour,
		}),
		produceDirectRequestsTotal: promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
			Name: "warpstream_produce_direct_requests_total",
			Help: "Total number of direct Produce requests issued to a Warpstream agent, by routing-time agent state (healthy, or demoted if any partition in the attempt is a probe). Each retry counts as a separate request.",
		}, []string{"agent_state"}),
		produceRequestsPrimaryTotal: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "warpstream_produce_requests_primary_total",
			Help: "Total number of primary Produce wire requests.",
		}),
		produceRequestsHedgeTotal: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "warpstream_produce_requests_hedge_total",
			Help: "Total number of hedging and retried Produce wire requests.",
		}),
		produceDirectRequestsFailedTotal: promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
			Name: "warpstream_produce_direct_requests_failed_total",
			Help: "Total number of direct Produce requests issued to a Warpstream agent that failed, by failure reason and routing-time agent state (healthy, or demoted if any partition in the attempt is a probe). The reason is a small set: canceled, timeout, transport, kafka_retriable_error, kafka_non_retriable_error, unknown, or a broker-call failure named unknown_broker, dial, tls, client_closed, or wire_other (a dial timeout is transport, not dial). Each retry counts as a separate request.",
		}, []string{"reason", "agent_state"}),
		produceRecordsTotal: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "warpstream_produce_records_total",
			Help: "Total number of records submitted to the client via Produce and ProduceSync.",
		}),
		produceRecordsFailedTotal: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "warpstream_produce_records_failed_total",
			Help: "Total number of records that failed to be produced after dispatch (wire failures, timeouts, canceled context). Records rejected before dispatch are counted by warpstream_produce_records_rejected_total instead.",
		}),
		produceRecordsRejectedTotal: promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
			Name: "warpstream_produce_records_rejected_total",
			Help: "Total number of records rejected by the client before any wire dispatch, by reason (record_too_large, no_agent_assigned).",
		}, []string{"reason"}),
		agentPoolAgentsUnique: agentpoolAgents.WithLabelValues(agentAddressLabelUnique),
		agentPoolAgentsShared: agentpoolAgents.WithLabelValues(agentAddressLabelShared),
		agentPoolExcludedLeaders: promauto.With(reg).NewGauge(prometheus.GaugeOpts{
			Name: "warpstream_agentpool_excluded_leaders",
			Help: "Number of partitions whose named leader NodeID was absent from the broker list of the last successful Metadata refresh, so the AgentPool excluded that leader. Produces to these partitions go to a stand-in while the pool has any agent; with an empty broker list they are rejected instead. 0 when no leader is excluded. Set on every successful refresh, including the constructor refresh; a failed refresh keeps the previous value. Topic-level Metadata errors and a partition Leader below 0 are not counted.",
		}),
		metadataRefreshResultsTotal: promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
			Name: "warpstream_metadata_refresh_results_total",
			Help: "Total number of live AgentPool Metadata refreshes, by trigger (periodic, on_demand) and result (membership_changed, unchanged, failed). membership_changed is the sorted Agent NodeID set only; leader-only or topic-only updates are unchanged. The constructor Refresh is not counted.",
		}, []string{"trigger", "result"}),
		clusterStatsAvailable: promauto.With(reg).NewGauge(prometheus.GaugeOpts{
			Name: "warpstream_cluster_stats_available",
			Help: "Whether the last ClusterStats compute returned a usable cluster view (1) or not (0). 0 until the first compute. While this is 0 the other warpstream_cluster_ gauges hold their last successful values.",
		}),
		clusterSlowFraction: promauto.With(reg).NewGauge(prometheus.GaugeOpts{
			Name: "warpstream_cluster_slow_fraction",
			Help: "Fraction of agents classified slow from the last successful ClusterStats compute, the value the Hedger's slow-fraction suppression gate is tested against. Held when a later compute has no view (see warpstream_cluster_stats_available). 0 until the first successful compute.",
		}),
		clusterSlowContributors: promauto.With(reg).NewGauge(prometheus.GaugeOpts{
			Name: "warpstream_cluster_slow_contributors",
			Help: "Denominator of warpstream_cluster_slow_fraction: agents with a measurable latency in the stats window. Held when a later compute has no view (see warpstream_cluster_stats_available). 0 until the first successful compute.",
		}),
		clusterFaultyFraction: promauto.With(reg).NewGauge(prometheus.GaugeOpts{
			Name: "warpstream_cluster_faulty_fraction",
			Help: "Fraction of agents classified faulty from the last successful ClusterStats compute, the value the Demoter's suppression gate and the Hedger's faulty-fraction gate are tested against. Held when a later compute has no view (see warpstream_cluster_stats_available). 0 until the first successful compute.",
		}),
		clusterFaultyContributors: promauto.With(reg).NewGauge(prometheus.GaugeOpts{
			Name: "warpstream_cluster_faulty_contributors",
			Help: "Denominator of warpstream_cluster_faulty_fraction: agents with any request tracked by this client in the stats window. Held when a later compute has no view (see warpstream_cluster_stats_available). 0 until the first successful compute.",
		}),
		produceWireRecordsTotal: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "produce_records_total",
			Help: "Total number of records written to the wire. Only successful produce requests are counted.",
		}),
		produceWireBatchesTotal: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "produce_batches_total",
			Help: "Total number of record batches written to the wire (one per partition per request). Only successful produce requests are counted.",
		}),
		produceWireBytesTotal: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "produce_bytes_total",
			Help: "Total number of uncompressed record bytes written to the wire. Only successful produce requests are counted.",
		}),
		produceWireCompressedBytesTotal: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "produce_compressed_bytes_total",
			Help: "Total number of compressed record bytes written to the wire. Only successful produce requests are counted.",
		}),
		produceRequestsAttemptsSuccess:     produceRequestAttempts.WithLabelValues("success"),
		produceRequestsAttemptsFailure:     produceRequestAttempts.WithLabelValues("failure"),
		produceDirectRequestLatencySuccess: produceDirectRequestLatency.WithLabelValues("success", ""),
		produceDirectRequestLatencyFailure: produceDirectRequestLatency.MustCurryWith(prometheus.Labels{"outcome": "failure"}),
	}
	// Create every series up front so the flush path never looks up labels and
	// all of them export at zero before the first flush.
	for k := range bufferKindCount {
		for r := range flushReasonCount {
			m.bufferFlushes[k][r] = bufferFlushes.WithLabelValues(bufferKindLabels[k], flushReasonLabels[r])
			m.bufferFlushEstimatedBytes[k][r] = bufferFlushEstimatedBytes.WithLabelValues(bufferKindLabels[k], flushReasonLabels[r])
			m.bufferFlushRecords[k][r] = bufferFlushRecords.WithLabelValues(bufferKindLabels[k], flushReasonLabels[r])
		}
	}
	return m
}

// observeBufferFlush records one nonempty AgentBuffer flush.
func (m *metrics) observeBufferFlush(kind bufferKind, reason flushReason, estimatedBytes int64, records int) {
	m.bufferFlushes[kind][reason].Inc()
	m.bufferFlushEstimatedBytes[kind][reason].Observe(float64(estimatedBytes))
	m.bufferFlushRecords[kind][reason].Observe(float64(records))
}

// observeMetadataRefresh records one refresh. Membership is the sorted Agent
// NodeID list; leader-only Metadata changes count as unchanged.
func (m *metrics) observeMetadataRefresh(trigger metadataRefreshTrigger, before, after []int32, err error) {
	result := metadataRefreshResultUnchanged
	switch {
	case err != nil:
		result = metadataRefreshResultFailed
	case membershipChanged(before, after):
		result = metadataRefreshResultMembershipChanged
	}
	m.metadataRefreshResultsTotal.WithLabelValues(string(trigger), result).Inc()
	if err != nil {
		return
	}
	added, removed := diffAgentMembership(before, after)
	if added > 0 {
		m.agentpoolAgentsChanged[agentpoolChurnAdded].Add(float64(added))
	}
	if removed > 0 {
		m.agentpoolAgentsChanged[agentpoolChurnRemoved].Add(float64(removed))
	}
}

// observeAgentAddresses publishes the address split of a successful refresh.
func (m *metrics) observeAgentAddresses(a addressStats) {
	m.agentPoolAgentsUnique.Set(float64(a.agents - a.shared))
	m.agentPoolAgentsShared.Set(float64(a.shared))
}

func (m *metrics) observeAttempt(role attemptRole, stats produceRequestStats) {
	m.produceAttemptRecords[role].Add(float64(stats.records))
	m.produceAttemptBytes[role].Add(float64(stats.compressedBytes))
}

// observeClusterStats records one ClusterStats compute. Without a view the
// value gauges keep their last successful reading rather than a fake 0;
// clusterStatsAvailable is what marks them stale.
func (m *metrics) observeClusterStats(stats ClusterStats, ok bool) {
	if !ok {
		m.clusterStatsAvailable.Set(0)
		return
	}
	m.clusterStatsAvailable.Set(1)
	m.clusterSlowFraction.Set(stats.SlowFraction)
	m.clusterSlowContributors.Set(float64(stats.SlowContributorsCount))
	m.clusterFaultyFraction.Set(stats.FaultyFraction)
	m.clusterFaultyContributors.Set(float64(stats.FaultyContributorsCount))
}

// kpromProducerStateMetricNames are the kprom metric names this client tracks
// itself instead of letting kprom emit them. kprom derives them from
// franz-go's producer state machine (OnProduceBatchWritten) and producer
// buffer, neither of which this client uses — it produces via raw
// Broker.Request — so kprom would report them as a constant zero. We register
// the same names with real values (the produceWire* counters above and the
// ClusterBuffer gauges) and drop kprom's versions to avoid a duplicate
// registration.
var kpromProducerStateMetricNames = []string{
	"produce_bytes_total",
	"produce_compressed_bytes_total",
	"produce_batches_total",
	"produce_records_total",
	"buffered_produce_records_total",
	"buffered_produce_bytes",
}

// newKpromMetrics builds the kprom hook with this client's standard
// fetch/produce detail config, registering on reg.
func newKpromMetrics(reg prometheus.Registerer) *kprom.Metrics {
	return kprom.NewMetrics("",
		kprom.Registerer(reg),
		kprom.FetchAndProduceDetail(kprom.Batches, kprom.Records, kprom.CompressedBytes, kprom.UncompressedBytes))
}

// filteringRegisterer wraps a prometheus.Registerer and silently drops
// registration of collectors whose fully-qualified metric name is blocked.
// kprom registers all of its metrics unconditionally, so this is how a subset
// is suppressed without forking kprom. A nil wrapped registerer makes every
// operation a no-op, so callers can pass one through to disable metrics.
type filteringRegisterer struct {
	prometheus.Registerer
	blocked map[string]struct{}
}

func newFilteringRegisterer(reg prometheus.Registerer, blocked ...string) *filteringRegisterer {
	set := make(map[string]struct{}, len(blocked))
	for _, name := range blocked {
		set[name] = struct{}{}
	}
	return &filteringRegisterer{Registerer: reg, blocked: set}
}

func (r *filteringRegisterer) Register(c prometheus.Collector) error {
	if r.Registerer == nil || r.isBlocked(c) {
		return nil
	}
	return r.Registerer.Register(c)
}

func (r *filteringRegisterer) MustRegister(cs ...prometheus.Collector) {
	for _, c := range cs {
		if err := r.Register(c); err != nil {
			panic(err)
		}
	}
}

func (r *filteringRegisterer) Unregister(c prometheus.Collector) bool {
	if r.Registerer == nil {
		return false
	}
	return r.Registerer.Unregister(c)
}

func (r *filteringRegisterer) isBlocked(c prometheus.Collector) bool {
	name, ok := collectorFQName(c)
	if !ok {
		return false
	}
	_, blocked := r.blocked[name]
	return blocked
}

// fqNameRe extracts the fqName from prometheus.Desc.String(), which has no
// public accessor for it.
var fqNameRe = regexp.MustCompile(`fqName: "([^"]*)"`)

// collectorFQName returns the fully-qualified name of a single-metric
// collector. kprom registers one collector per metric, so reading the first
// Desc is sufficient.
func collectorFQName(c prometheus.Collector) (string, bool) {
	ch := make(chan *prometheus.Desc, 2)
	c.Describe(ch)
	select {
	case desc := <-ch:
		if desc == nil {
			return "", false
		}
		m := fqNameRe.FindStringSubmatch(desc.String())
		if len(m) < 2 {
			return "", false
		}
		return m[1], true
	default:
		return "", false
	}
}

func (m *metrics) hedgeCandidateSet(state primaryState, candidates, maxHedgeAgents int) prometheus.Counter {
	primary := primaryStateLabelHealthy
	if state == primaryStateDemoted {
		primary = primaryStateLabelDemoted
	}
	return m.hedgeCandidateSets.WithLabelValues(primary, strconv.Itoa(candidates), strconv.FormatBool(candidates == maxHedgeAgents-1))
}
