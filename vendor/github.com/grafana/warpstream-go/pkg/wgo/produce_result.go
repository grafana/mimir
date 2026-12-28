package wgo

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"sync"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// kerrNoError is the Kafka ErrorCode value that signals "no error".
const kerrNoError int16 = 0

var (
	errEmptyProduceResult        = errors.New("empty ProduceResult: both resp and err are nil")
	errIncompleteProduceResponse = errors.New("produce response omits requested partitions")
)

// ProduceResult carries the outcome of a produce request.
type ProduceResult struct {
	resp *kmsg.ProduceResponse
	err  error

	// Primary-batch codecs; hedge re-encoding is not reflected here.
	compressionTypes map[topicPartition]uint8
}

// scopedProduceResult is a read-only view of one shared flush's result,
// restricted to the partitions sent by one attempt.
type scopedProduceResult struct {
	raw ProduceResult
	own map[topicPartition]struct{}
	err error
	// allOwned means every entry in raw.resp belongs to own, so repeated
	// ownership checks can skip the map lookup.
	allOwned bool
}

func scopeProduceResultToPartitions(res ProduceResult, own map[topicPartition]struct{}) scopedProduceResult {
	scoped := scopedProduceResult{
		raw:      res,
		own:      own,
		err:      res.err,
		allOwned: res.resp != nil,
	}
	if res.resp == nil {
		if scoped.err == nil {
			scoped.err = errEmptyProduceResult
		}
		return scoped
	}
	for _, t := range res.resp.Topics {
		for _, p := range t.Partitions {
			if _, ok := own[topicPartition{topic: t.Topic, partition: p.Partition}]; !ok {
				scoped.allOwned = false
				continue
			}
			if scoped.err == nil && p.ErrorCode != kerrNoError {
				scoped.err = kerr.ErrorForCode(p.ErrorCode)
			}
		}
	}
	return scoped
}

// error returns the error visible to this attempt's partitions.
func (r scopedProduceResult) error() error {
	return r.err
}

func (r scopedProduceResult) owns(tp topicPartition) bool {
	if r.allOwned {
		return true
	}
	_, ok := r.own[tp]
	return ok
}

// succeeded reports whether ProduceResult is fully-successful.
func (r ProduceResult) succeeded() bool {
	// error() is the single predicate: it returns nil only for a fully-successful result
	// (an empty result is not).
	return r.error() == nil
}

// error returns the error to surface for a failed produce result.
// Returns nil only for a fully-successful result; an empty result (both
// fields nil) returns errEmptyProduceResult.
func (r ProduceResult) error() error {
	// Transport-level errors win.
	if r.err != nil {
		return r.err
	}
	if r.resp == nil {
		return errEmptyProduceResult
	}
	// The first non-zero per-partition ErrorCode, if any.
	return parseProduceResponse(r.resp)
}

// produceResultErr is the classification of a produce error.
type produceResultErr struct {
	// The original error.
	err error

	// Low-cardinality and stable reason label for metrics.
	reason string

	// Whether this error should be considered as retriable.
	retriable bool

	// Kafka error code to use. Guaranteed to always be non-zero.
	code int16
}

// getProduceResultErr classifies err into a produceResultErr.
func getProduceResultErr(err error) produceResultErr {
	switch {
	case errors.Is(err, context.Canceled):
		return produceResultErr{err: err, reason: "canceled", retriable: false, code: kerr.RequestTimedOut.Code}
	case errors.Is(err, context.DeadlineExceeded):
		return produceResultErr{err: err, reason: "timeout", retriable: true, code: kerr.RequestTimedOut.Code}
	case kerr.IsRetriable(err):
		code := kerr.UnknownServerError.Code
		var kerrErr *kerr.Error
		if errors.As(err, &kerrErr) {
			code = kerrErr.Code
		}
		return produceResultErr{err: err, reason: "kafka_retriable_error", retriable: true, code: code}
	case kgo.IsRetryableBrokerErr(err):
		return produceResultErr{err: err, reason: "transport", retriable: true, code: kerr.UnknownServerError.Code}
	}
	// Distinguish a known-but-non-retriable kerr error (MessageTooLarge,
	// auth, etc.) from anything else. Unknown errors stay non-retriable: we
	// don't know whether retrying is safe, and the conservative choice is to
	// surface the error rather than spin.
	if kerrErr := (*kerr.Error)(nil); errors.As(err, &kerrErr) {
		return produceResultErr{err: err, reason: "kafka_non_retriable_error", retriable: false, code: kerrErr.Code}
	}
	// TLS failures and a closed client are not retriable. Other wire failures
	// may succeed on another agent; use retriable Kafka codes so retryability
	// is preserved when only the code survives.
	if wire := (*wireError)(nil); errors.As(err, &wire) {
		reason, code, retriable := "wire_other", kerr.NetworkException.Code, true
		switch {
		case errors.Is(err, kgo.ErrClientClosed):
			reason, code, retriable = "client_closed", kerr.UnknownServerError.Code, false
		case isTLSErr(err):
			reason, code, retriable = "tls", kerr.UnknownServerError.Code, false
		case isUnknownBrokerErr(err):
			reason, code = "unknown_broker", kerr.BrokerNotAvailable.Code
		case isNonTimeoutDialErr(err):
			reason = "dial"
		}
		return produceResultErr{err: err, reason: reason, retriable: retriable, code: code}
	}
	return produceResultErr{err: err, reason: "unknown", retriable: false, code: kerr.UnknownServerError.Code}
}

type wireError struct {
	err error
}

func (e *wireError) Error() string { return e.err.Error() }

func (e *wireError) Unwrap() error { return e.err }

// franz-go's missing-node error is unexported. v1.21.6 and v1.22.1 both use this text.
func isUnknownBrokerErr(err error) bool {
	for err != nil {
		if err.Error() == "unknown broker" {
			return true
		}
		err = errors.Unwrap(err)
	}
	return false
}

func isNonTimeoutDialErr(err error) bool {
	op := (*net.OpError)(nil)
	return errors.As(err, &op) && op.Op == "dial" && !op.Timeout()
}

func isTLSErr(err error) bool {
	verify := (*tls.CertificateVerificationError)(nil)
	alert := tls.AlertError(0)
	header := tls.RecordHeaderError{}
	invalid := x509.CertificateInvalidError{}
	host := x509.HostnameError{}
	unknown := x509.UnknownAuthorityError{}
	constraint := x509.ConstraintViolationError{}
	roots := (*x509.SystemRootsError)(nil)
	return errors.As(err, &verify) || errors.As(err, &alert) || errors.As(err, &header) ||
		errors.As(err, &invalid) || errors.As(err, &host) || errors.As(err, &unknown) ||
		errors.As(err, &constraint) || errors.As(err, &roots)
}

// produceResultAccumulator merges the outcomes of one or more produce
// attempts into a single merged response, tracking which topic-
// partitions still need work and whether the caller should abort.
//
// Warpstream-specific assumption: a single Produce request to one agent
// is all-or-nothing. accumulate() treats any response with at least one
// per-partition error as a whole-call failure — successful per-partition
// entries inside such a response are dropped and re-produced on retry.
//
// This Warpstream client has been designed for use cases where duplicated
// produced records are tolerated.
type produceResultAccumulator struct {
	mu       sync.Mutex
	pending  map[topicPartition]encodedTopicPartitionRecords
	resolved map[topicPartition]kmsg.ProduceResponseTopicPartition
	// failed holds the most recent per-partition entry with a non-zero
	// ErrorCode for partitions still in pending. response() prefers
	// these over a synthesized code so the caller sees the actual error
	// each agent reported. An entry is dropped when the partition is
	// later resolved (success supersedes prior failure).
	failed map[topicPartition]kmsg.ProduceResponseTopicPartition

	lastErr produceResultErr
	aborted bool

	responseVersion        int16
	responseThrottleMillis int32
	responseTopicIDs       map[string][16]byte
}

// newProduceResultAccumulator returns an accumulator seeded with the
// topic-partitions to produce. Duplicate (topic, partition) keys return
// an error.
func newProduceResultAccumulator(partitions []encodedTopicPartitionRecords) (*produceResultAccumulator, error) {
	a := &produceResultAccumulator{
		pending:          make(map[topicPartition]encodedTopicPartitionRecords, len(partitions)),
		resolved:         make(map[topicPartition]kmsg.ProduceResponseTopicPartition),
		failed:           make(map[topicPartition]kmsg.ProduceResponseTopicPartition),
		responseTopicIDs: make(map[string][16]byte),
	}
	for _, p := range partitions {
		key := topicPartition{topic: p.topic, partition: p.partition}
		if _, exists := a.pending[key]; exists {
			// Reject duplicates: the merge logic assumes one entry per key.
			return nil, fmt.Errorf("duplicate topic-partition in input: topic=%q partition=%d", p.topic, p.partition)
		}
		a.pending[key] = p
	}
	return a, nil
}

// remaining returns the partitions still pending, each carrying its pre-encoded
// batch.
func (a *produceResultAccumulator) remaining() []encodedTopicPartitionRecords {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]encodedTopicPartitionRecords, 0, len(a.pending))
	for _, p := range a.pending {
		out = append(out, p)
	}
	return out
}

// accumulate folds one produce attempt's outcome into the merged state. The
// scoped view prevents another attempt's entries from affecting this one.
func (a *produceResultAccumulator) accumulate(res scopedProduceResult) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if resErr := res.error(); resErr != nil {
		// On failure nothing is resolved (whole-call failure under the
		// all-or-nothing assumption); record the err and abort when
		// it's non-retriable so the caller can stop retrying.
		a.lastErr = getProduceResultErr(resErr)
		if !a.lastErr.retriable {
			a.aborted = true
		}
		// Capture per-partition error entries so response() can surface
		// the actual error each agent reported for partitions that end
		// up exhausting their retry budget.
		if res.raw.resp != nil {
			for _, t := range res.raw.resp.Topics {
				for _, entry := range t.Partitions {
					if entry.ErrorCode == kerrNoError {
						continue
					}
					tp := topicPartition{topic: t.Topic, partition: entry.Partition}
					if !res.owns(tp) {
						continue
					}
					// Only track partitions we're still waiting on; a stray
					// partition the broker returned but we never requested
					// would never resolve, so it must not enter failed.
					if _, ok := a.pending[tp]; !ok {
						continue
					}
					a.failed[tp] = entry
				}
			}
		}
		return
	}

	// Capture wire metadata once. Version is identical across calls;
	// ThrottleMillis is the max so the most-throttling agent wins. The value
	// is propagated to the caller but intentionally not enforced here: this
	// client steers load via hedging/demotion, not by sleeping on a
	// broker-requested throttle.
	if a.responseVersion == 0 {
		a.responseVersion = res.raw.resp.Version
	}
	a.responseThrottleMillis = max(a.responseThrottleMillis, res.raw.resp.ThrottleMillis)

	// Resolve every partition in the response. A success also drops
	// any prior failed entry — success supersedes a previously-
	// reported failure.
	for _, t := range res.raw.resp.Topics {
		ownedTopic := false
		for _, entry := range t.Partitions {
			tp := topicPartition{topic: t.Topic, partition: entry.Partition}
			if !res.owns(tp) {
				continue
			}
			ownedTopic = true
			a.resolved[tp] = entry
			delete(a.pending, tp)
			delete(a.failed, tp)
		}
		if ownedTopic && t.TopicID != ([16]byte{}) {
			if _, ok := a.responseTopicIDs[t.Topic]; !ok {
				a.responseTopicIDs[t.Topic] = t.TopicID
			}
		}
	}
}

// terminalErr reports whether the abort policy stopped retries, and the error
// that tripped it.
func (a *produceResultAccumulator) terminalErr() (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.aborted {
		return false, nil
	}
	return true, a.lastErr.err
}

// done reports whether the caller should stop retrying.
func (a *produceResultAccumulator) done() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.pending) == 0 || a.aborted
}

// result builds the final ProduceResult that the caller should surface.
func (a *produceResultAccumulator) result() ProduceResult {
	a.mu.Lock()
	defer a.mu.Unlock()

	resp := a.responseLocked()

	if len(a.pending) == 0 {
		// Every partition has a terminal entry. Per-partition codes in
		// resp carry any per-partition errors; the leg overall succeeded
		// enough to not need a retry-exhausted envelope.
		return ProduceResult{resp: resp}
	}

	if a.lastErr.err != nil {
		// A leg reported an error and partitions remain pending: surface
		// the specific kerr, wrapped in kgo.ErrRecordTimeout, because we
		// can consider it like "response not received in time".
		return ProduceResult{resp: resp, err: fmt.Errorf("%w: %w", kgo.ErrRecordTimeout, a.lastErr.err)}
	}

	// Pending partitions but no failure was observed (e.g. partial
	// response coverage with successful per-partition codes): bare
	// retry-exhausted envelope.
	return ProduceResult{resp: resp, err: kgo.ErrRecordTimeout}
}

// responseLocked merges every accumulated outcome into a single
// response. Caller must hold a.mu.
func (a *produceResultAccumulator) responseLocked() *kmsg.ProduceResponse {
	merged := &kmsg.ProduceResponse{
		Version:        a.responseVersion,
		ThrottleMillis: a.responseThrottleMillis,
	}
	topicIdx := map[string]int{}
	getOrAddTopic := func(topic string) int {
		if idx, ok := topicIdx[topic]; ok {
			return idx
		}
		idx := len(merged.Topics)
		t := kmsg.ProduceResponseTopic{Topic: topic}
		if id, ok := a.responseTopicIDs[topic]; ok {
			t.TopicID = id
		}
		merged.Topics = append(merged.Topics, t)
		topicIdx[topic] = idx
		return idx
	}

	for tp, entry := range a.resolved {
		idx := getOrAddTopic(tp.topic)
		merged.Topics[idx].Partitions = append(merged.Topics[idx].Partitions, entry)
	}

	// Pending entries: prefer the most-recent per-partition entry we
	// recorded from a failed leg so callers see the actual error each
	// agent reported. Fall back to a synthesized code when we never
	// saw a per-partition entry: use the most recent leg's kerr code
	// (preserving the specific failure through perPartitionDone) when
	// any failure was observed; otherwise REQUEST_TIMED_OUT, which
	// perPartitionDone wraps into kgo.ErrRecordTimeout (the writer's
	// retry-exhausted signal).
	syntheticCode := kerr.RequestTimedOut.Code
	if a.lastErr.code != 0 {
		syntheticCode = a.lastErr.code
	}
	for tp := range a.pending {
		idx := getOrAddTopic(tp.topic)
		entry, ok := a.failed[tp]
		if !ok {
			entry = kmsg.ProduceResponseTopicPartition{
				Partition: tp.partition,
				ErrorCode: syntheticCode,
			}
		}
		merged.Topics[idx].Partitions = append(merged.Topics[idx].Partitions, entry)
	}

	return merged
}

// selectProduceResult picks which produce outcome ProduceSync should surface.
func selectProduceResult(primary, fallback ProduceResult) ProduceResult {
	if primary.succeeded() {
		return primary
	}
	if fallback.err == nil {
		return fallback
	}
	if primary.err != nil {
		// Both transport-errored. Prefer fallback's resp: it encodes the
		// accumulator's per-partition view (strictly richer than
		// primary's resp once primary has failed transport-level).
		return ProduceResult{
			resp: fallback.resp,
			err:  fmt.Errorf("%w: %w", primary.err, fallback.err),
		}
	}
	if fallback.resp != nil {
		// Primary failed via per-partition codes only (no transport err), so it
		// resolved nothing under the all-or-nothing leg model. The fallback
		// merges produce attempts across multiple agents, so its response can
		// carry partitions a hedge leg landed even alongside its error — that
		// richer view wins.
		return fallback
	}
	return primary
}

func firstMissingProducePartition(resp *kmsg.ProduceResponse, requested []encodedTopicPartitionRecords) (topicPartition, bool) {
	seen := make(map[topicPartition]struct{})
	if resp != nil {
		for _, t := range resp.Topics {
			for _, p := range t.Partitions {
				seen[topicPartition{topic: t.Topic, partition: p.Partition}] = struct{}{}
			}
		}
	}
	for _, r := range requested {
		tp := topicPartition{topic: r.topic, partition: r.partition}
		if _, ok := seen[tp]; !ok {
			return tp, true
		}
	}
	return topicPartition{}, false
}
