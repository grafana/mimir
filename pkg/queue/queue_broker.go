// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/scheduler/queue/user_queues.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package queue

import (
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/grafana/mimir/pkg/queue/tree"
)

// UnknownDimension is used internally when a caller submits a request with an
// empty queueDimension string. Callers (e.g. the scheduler) define their own
// dimension vocabularies; the queue treats them as opaque routing labels. It is
// exported so callers that need the same "no dimension" bucket the queue uses
// (notably the scheduler's QueryComponentUtilization) can reference it directly
// rather than redeclaring the literal.
// With preferred queue dimensions, the queue also files a queue dimension outside the list under UnknownDimension.
const UnknownDimension = "unknown"

// tenantItem is the queue's internal wrapper for an enqueued Item.
// queueDimension is the first-layer queue dimension to enqueue under (e.g. a
// query component name); the tenantID is appended internally to form the full
// queue path.
type tenantItem struct {
	tenantID       string
	queueDimension string
	item           Item
	// reservation is set when the item is a member of a reservation. The item then uses a slot of
	// that reservation.
	reservation *Reservation
}

// queueBroker encapsulates access to the Tree queue for pending requests, and brokers logic dependencies between
// consumer connections and tenant-consumer assignments (e.g., assigning newly-connected consumers to tenants, or
// reshuffling consumers when a consumer has disconnected).
type queueBroker struct {
	tree tree.Tree

	tenantConsumerAssignments *tenantConsumerShards
	consumerConnections       *consumerConnections

	maxTenantQueueSize int

	// idleSlotsByTenant holds, per tenant, the number of idle slots: the sum of slots - queued over
	// the tenant's open reservations. A tenant with no idle slot has no entry. It is not a
	// queueTenant field, because a reservation does not create the tenant. So the tenant lifecycle
	// stays in step with the tree's tenant order.
	idleSlotsByTenant map[string]int

	dimensionMetrics *DimensionMetrics
	// countersByDimension holds the counters of dimensionMetrics, resolved at the first dequeue of
	// each pair of queue dimension and preferred queue dimension. newQueueBroker resolves the
	// preferred series of each preferred queue dimension at once.
	countersByDimension map[dimensionCountersKey]dimensionCounters
	// preferredQueueDimensions is empty without preferred queue dimensions.
	preferredQueueDimensions []string
}

// dimensionCountersKey holds the queue dimension of a dequeue, the preferred queue dimension of the
// consumer-worker, and the position of the queue dimension in the walk of the consumer-worker.
// The preferred queue dimension and the walk position are empty without preferred queue dimensions.
type dimensionCountersKey struct {
	dimension          string
	preferredDimension string
	walks              string
}

type dimensionCounters struct {
	dequeues      prometheus.Counter
	nodeDeletions prometheus.Counter
}

// newQueueBroker returns a queueBroker. A nil dimensionMetrics turns the dimension counters off.
// With empty preferredQueueDimensions, the root algorithm maps worker IDs to the queue dimensions that exist.
// Otherwise each worker ID gets a preferred queue dimension from preferredQueueDimensions.
func newQueueBroker(
	maxTenantQueueSize int,
	forgetDelay time.Duration,
	dimensionMetrics *DimensionMetrics,
	preferredQueueDimensions []string,
) *queueBroker {
	qc := newConsumerConnections(forgetDelay, len(preferredQueueDimensions) > 0)
	tqas := newTenantConsumerAssignments()
	var treeQueue tree.Tree
	var err error
	var rootAlgo tree.QueuingAlgorithm = tree.NewConsumerWorkerQueuePriorityAlgo()
	if len(preferredQueueDimensions) > 0 {
		rootAlgo = tree.NewConsumerWorkerPreferredNodeAlgo(preferredQueueDimensions)
	}
	algos := []tree.QueuingAlgorithm{
		rootAlgo,              // root; algorithm selects query component based on worker ID
		tqas.queuingAlgorithm, // query components; algorithm selects tenants
	}
	treeQueue, err = tree.NewTree(algos...)

	// An error building the tree is fatal; we must panic
	if err != nil {
		panic(fmt.Sprintf("error creating the tree queue: %v", err))
	}
	qb := &queueBroker{
		tree:                      treeQueue,
		consumerConnections:       qc,
		tenantConsumerAssignments: tqas,
		maxTenantQueueSize:        maxTenantQueueSize,
		idleSlotsByTenant:         map[string]int{},
		dimensionMetrics:          dimensionMetrics,
		countersByDimension:       map[dimensionCountersKey]dimensionCounters{},

		preferredQueueDimensions: preferredQueueDimensions,
	}
	if dimensionMetrics != nil {
		for _, dim := range preferredQueueDimensions {
			qb.dimensionCounters(dimensionCountersKey{dimension: dim, preferredDimension: dim, walks: "0"})
		}
	}

	return qb
}

// dimensionCounters returns the counters of key, and resolves them at the first call for key.
func (qb *queueBroker) dimensionCounters(key dimensionCountersKey) dimensionCounters {
	if counters, ok := qb.countersByDimension[key]; ok {
		return counters
	}
	counters := dimensionCounters{
		dequeues:      qb.dimensionMetrics.Dequeues.WithLabelValues(key.dimension, key.preferredDimension, key.walks),
		nodeDeletions: qb.dimensionMetrics.NodeDeletions.WithLabelValues(key.dimension),
	}
	qb.countersByDimension[key] = counters
	return counters
}

func (qb *queueBroker) isEmpty() bool {
	return qb.tree.IsEmpty()
}

func (qb *queueBroker) itemCount() int {
	return qb.tree.ItemCount()
}

// enqueueItemBack is the standard interface to enqueue items for dispatch to consumers.
//
// Tenants and tenant-consumer shuffle sharding relationships are managed internally as needed.
func (qb *queueBroker) enqueueItemBack(item *tenantItem, tenantMaxConsumers int) error {
	if item.tenantID == "" {
		return ErrInvalidTenantID
	}
	// Check the cap before the tenant is created. A rejected item adds nothing to the tree, so it
	// must not register the tenant. Reservations can fill the cap with a tenant that has no item.
	// The check uses >= instead of occupancy+1 >, which wraps when occupancy is math.MaxInt.
	if qb.tenantOccupancy(item.tenantID) >= qb.maxTenantQueueSize {
		return ErrTooManyRequests
	}

	err := qb.tenantConsumerAssignments.createOrUpdateTenant(item.tenantID, tenantMaxConsumers)
	if err != nil {
		return err
	}
	return qb.tree.EnqueueBackByPath(qb.queuePath(item), item)
}

// tenantOccupancy returns the queued items plus the idle slots for tenantID.
// Every admission check uses it, so a reservation counts against the cap for all callers.
func (qb *queueBroker) tenantOccupancy(tenantID string) int {
	queued, idle := qb.tenantQueuedAndIdle(tenantID)
	return queued + idle
}

// tenantQueuedAndIdle returns the queued items and the idle slots for tenantID.
func (qb *queueBroker) tenantQueuedAndIdle(tenantID string) (queued, idle int) {
	return qb.tenantConsumerAssignments.queuingAlgorithm.TotalQueueSizeForTenant(tenantID), qb.idleSlotsByTenant[tenantID]
}

// enqueueItemFront should only be used for re-enqueueing previously dequeued items
// to the front of the queue when there was a failure in dispatching to a consumer.
//
// max tenant queue size checks are skipped even though queue size violations
// are not expected to occur when re-enqueuing a previously dequeued item.
func (qb *queueBroker) enqueueItemFront(item *tenantItem, tenantMaxConsumers int) error {
	err := qb.tenantConsumerAssignments.createOrUpdateTenant(item.tenantID, tenantMaxConsumers)
	if err != nil {
		return err
	}
	return qb.tree.EnqueueFrontByPath(qb.queuePath(item), item)
}

// reserveForTenant reserves slots queue slots against tenantID's per-tenant queue cap. The
// check includes the queued items and the idle slots. A slots value above the cap returns
// ErrReservationExceedsCap, because it can never succeed.
func (qb *queueBroker) reserveForTenant(tenantID string, slots int) error {
	if tenantID == "" {
		return ErrInvalidTenantID
	}
	if slots <= 0 {
		return errInvalidReservationSlots
	}
	if slots > qb.maxTenantQueueSize {
		return ErrReservationExceedsCap
	}
	queued, idle := qb.tenantQueuedAndIdle(tenantID)
	// The check subtracts instead of adding. occupancy+slots can wrap negative.
	if slots > qb.maxTenantQueueSize-queued-idle {
		return &ReservationRejectedError{Requested: slots, Queued: queued, Idle: idle, MaxTenantQueueSize: qb.maxTenantQueueSize}
	}

	qb.idleSlotsByTenant[tenantID] += slots
	return nil
}

// releaseForTenant releases slots idle slots for tenantID. A release larger than the idle slots
// deletes the tenant's entry and returns the excess as leaked. A leak is a caller bug.
func (qb *queueBroker) releaseForTenant(tenantID string, slots int) (leaked int) {
	idle := qb.idleSlotsByTenant[tenantID]
	if slots >= idle {
		delete(qb.idleSlotsByTenant, tenantID)
		return slots - idle
	}
	qb.idleSlotsByTenant[tenantID] = idle - slots
	return 0
}

// enqueueReservedItemBack inserts item and uses one of its tenant's idle slots, with no cap
// check. The caller must make sure that the item's reservation has an idle slot. leaked is true
// when the tenant had no idle slot. A leak is a caller bug.
func (qb *queueBroker) enqueueReservedItemBack(item *tenantItem, tenantMaxConsumers int) (leaked bool, err error) {
	err = qb.tenantConsumerAssignments.createOrUpdateTenant(item.tenantID, tenantMaxConsumers)
	if err != nil {
		return false, err
	}
	if err := qb.tree.EnqueueBackByPath(qb.queuePath(item), item); err != nil {
		return false, err
	}

	idle := qb.idleSlotsByTenant[item.tenantID]
	if idle <= 1 {
		delete(qb.idleSlotsByTenant, item.tenantID)
	} else {
		qb.idleSlotsByTenant[item.tenantID] = idle - 1
	}
	return idle < 1, nil
}

// returnSlotForTenant returns one slot to tenantID's idle slots, after the dequeue of an item
// whose reservation is still open.
func (qb *queueBroker) returnSlotForTenant(tenantID string) {
	qb.idleSlotsByTenant[tenantID]++
}

// queuePath returns the two-level queue path for an enqueued tenantItem:
// the first-layer queue dimension (typically a query component name)
// supplied by the caller, followed by the tenantID.
// An empty queue dimension goes under UnknownDimension. With preferred queue dimensions,
// a queue dimension outside the list also goes under UnknownDimension, so every node is in the list.
func (qb *queueBroker) queuePath(item *tenantItem) tree.QueuePath {
	dim := item.queueDimension
	if dim == "" || (len(qb.preferredQueueDimensions) > 0 && !slices.Contains(qb.preferredQueueDimensions, dim)) {
		dim = UnknownDimension
	}
	return tree.QueuePath{dim, item.tenantID}
}

func (qb *queueBroker) dequeueItemForConsumer(
	dequeueReq *ConsumerWorkerDequeueRequest,
) (
	*tenantItem,
	*queueTenant,
	int,
	error,
) {
	// check if consumer is registered and is not shutting down
	if !qb.consumerConnections.consumerIsAvailable(dequeueReq.ConsumerID) {
		return nil, nil, qb.tenantConsumerAssignments.queuingAlgorithm.TenantOrderIndex(), ErrConsumerShuttingDown
	}

	// check if the specific consumer-worker connection was deregistered since its dequeue request was submitted
	if dequeueReq.WorkerID == unregisteredWorkerID {
		return nil, nil, qb.tenantConsumerAssignments.queuingAlgorithm.TenantOrderIndex(), ErrConsumerWorkerDisconnected
	}

	var queuePath tree.QueuePath
	var queueElement any
	queuePath, queueElement = qb.tree.Dequeue(
		&tree.DequeueArgs{
			ConsumerID:      dequeueReq.ConsumerID,
			WorkerID:        dequeueReq.WorkerID,
			LastTenantIndex: dequeueReq.lastTenantIndex.last,
		})

	if queueElement == nil {
		return nil, nil, qb.tenantConsumerAssignments.queuingAlgorithm.TenantOrderIndex(), nil
	}

	// re-casting to same type it was enqueued as; panic would indicate a bug
	item := queueElement.(*tenantItem)
	tenantID := item.tenantID

	// queuePath[0] is the queue dimension. Without preferred queue dimensions, the tree deletes the
	// dimension's node when the dequeue empties it.
	if qb.dimensionMetrics != nil {
		key := dimensionCountersKey{dimension: queuePath[0]}
		if len(qb.preferredQueueDimensions) > 0 {
			key.preferredDimension = tree.PreferredNode(qb.preferredQueueDimensions, dequeueReq.WorkerID)
			key.walks = strconv.Itoa(tree.WalkPosition(qb.preferredQueueDimensions, dequeueReq.WorkerID, queuePath[0]))
		}
		counters := qb.dimensionCounters(key)
		counters.dequeues.Inc()
		if qb.tree.GetNode(queuePath[:1]) == nil {
			counters.nodeDeletions.Inc()
		}
	}

	var tenant *queueTenant
	if tenantID != "" {
		tenant = qb.tenantConsumerAssignments.tenantsByID[tenantID]
	}

	queueNodeAfterDequeue := qb.tree.GetNode(queuePath)
	if queueNodeAfterDequeue == nil && qb.tenantConsumerAssignments.queuingAlgorithm.TotalQueueSizeForTenant(tenantID) == 0 {
		// queue node was deleted due to being empty after dequeue, and there are no remaining queue items for this tenant
		qb.tenantConsumerAssignments.removeTenant(tenantID)
	}

	return item, tenant, qb.tenantConsumerAssignments.queuingAlgorithm.TenantOrderIndex(), nil
}

// below methods simply pass through to the queueBroker's tenantConsumerShards; this layering could be skipped
// but there is no reason to make consumers know that they need to call through to the tenantConsumerShards.

func (qb *queueBroker) addConsumerWorkerConn(conn *ConsumerWorkerConn) (resharded bool) {
	// if conn is for a new consumer, we need to recompute tenant consumer relationship; otherwise, we don't reshard
	if addConsumer := qb.consumerConnections.addConsumerWorkerConn(conn); addConsumer {
		qb.tenantConsumerAssignments.addConsumer(conn.ConsumerID)
		return qb.tenantConsumerAssignments.recomputeTenantConsumers()
	}
	return false
}

func (qb *queueBroker) removeConsumerWorkerConn(conn *ConsumerWorkerConn, now time.Time) (resharded bool, freedWorkerID int) {
	// if we're removing the last active connection for the consumer, the consumer may need to be removed
	removedConsumer, freedWorkerID := qb.consumerConnections.removeConsumerWorkerConn(conn, now)
	if removedConsumer {
		return qb.tenantConsumerAssignments.removeConsumers(conn.ConsumerID), freedWorkerID
	}
	return false, freedWorkerID
}

// notifyConsumerShutdown handles a graceful shutdown notification from a consumer.
// Returns true if tenant-consumer reshard was triggered.
func (qb *queueBroker) notifyConsumerShutdown(consumerID string) (resharded bool) {
	if removedConsumer := qb.consumerConnections.shutdownConsumer(consumerID); removedConsumer {
		return qb.tenantConsumerAssignments.removeConsumers(consumerID)
	}
	return false
}

// forgetDisconnectedConsumers removes all consumers which have had zero connections for longer than the forget delay.
// Returns true if tenant-consumer reshard was triggered.
func (qb *queueBroker) forgetDisconnectedConsumers(now time.Time) (resharded bool) {
	return qb.tenantConsumerAssignments.removeConsumers(qb.consumerConnections.removeForgettableConsumers(now)...)
}
