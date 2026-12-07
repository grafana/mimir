package cache

import (
	"sync"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/grafana/gomemcache/memcache"
	"github.com/pkg/errors"
)

var errAsyncQueueFull = errors.New("the async queue is full")

type asyncQueue struct {
	stopCh  chan struct{}
	queueCh chan func()

	workers sync.WaitGroup
}

func newAsyncQueue(length, maxConcurrency int) *asyncQueue {
	q := &asyncQueue{
		stopCh:  make(chan struct{}),
		queueCh: make(chan func(), length),
	}
	// Start a number of goroutines - processing async operations - equal
	// to the max concurrency we have.
	q.workers.Add(maxConcurrency)
	for i := 0; i < maxConcurrency; i++ {
		go q.asyncQueueProcessLoop()
	}
	return q
}

// submit adds an operation to the queue or returns an error if the queue is full
func (q *asyncQueue) submit(op func()) error {
	select {
	case q.queueCh <- op:
		return nil
	default:
		return errAsyncQueueFull
	}
}

func (q *asyncQueue) stop() {
	close(q.stopCh)
	q.workers.Wait()
}

func (q *asyncQueue) asyncQueueProcessLoop() {
	defer q.workers.Done()

	for {
		select {
		case op := <-q.queueCh:
			op()
		case <-q.stopCh:
			return
		}
	}
}

type batchDetails struct {
	duration time.Duration
	sizes    []int
	res      memcache.StorageMultiResult
	err      error
}

type batchingQueueResultHandler interface {
	handle(details batchDetails)
}

type batchingQueue struct {
	currentMtx  sync.Mutex
	currentSize int
	currentAge  time.Time
	current     []*memcache.Item

	workers sync.WaitGroup
	queueCh chan []*memcache.Item
	stopCh  chan struct{}

	client      memcachedClientBackend
	resHandler  batchingQueueResultHandler
	serverBatch int

	flushEntries int
	flushSize    int
	flushAge     time.Duration
}

func newBatchingQueue(
	client memcachedClientBackend,
	resHandler batchingQueueResultHandler,
	queueSize int,
	concurrency int,
	serverBatch int,
	flushEntries int,
	flushSize int,
	flushAge time.Duration,
) *batchingQueue {
	q := &batchingQueue{
		stopCh:      make(chan struct{}),
		queueCh:     make(chan []*memcache.Item, queueSize),
		client:      client,
		resHandler:  resHandler,
		serverBatch: serverBatch,

		flushEntries: flushEntries,
		flushSize:    flushSize,
		flushAge:     flushAge,
	}

	// Add the total number of workers we're running plus one for the
	// main loop that handles flushing batches when they are old enough.
	q.workers.Add(concurrency + 1)
	for i := 0; i < concurrency; i++ {
		go q.worker()
	}

	go q.run()
	return q
}

func (q *batchingQueue) submit(item *memcache.Item) error {
	q.currentMtx.Lock()
	defer q.currentMtx.Unlock()

	// If we need to flush the current batch but can't, don't accept this item.
	if q.shouldFlushLocked() && !q.tryFlushLocked() {
		return errAsyncQueueFull
	}

	// Reset the age of this batch of items if there are none queued and we're
	// about to queue one or if we just flushed the existing batch and are going
	// to queue one.
	if len(q.current) == 0 {
		q.currentAge = time.Now()
	}

	q.current = append(q.current, item)
	q.currentSize += len(item.Key) + len(item.Value)

	// If the current batch is eligible to be flushed by number of entries or
	// size, try to flush it now. This reduces latency since we aren't waiting
	// for a "full" batch to be flushed by age.
	if q.shouldFlushLocked() {
		_ = q.tryFlushLocked()
	}

	return nil
}

func (q *batchingQueue) shouldFlushLocked() bool {
	if len(q.current) == 0 {
		return false
	}

	if len(q.current) >= q.flushEntries {
		return true
	}

	if q.currentSize >= q.flushSize {
		return true
	}

	return false
}

func (q *batchingQueue) tryFlushLocked() bool {
	select {
	case q.queueCh <- q.current:
		q.current = nil
		q.currentSize = 0
		// Note that we aren't setting currentAge here. We only set
		// it once there is at least one item in the batch since we
		// want to flush when an item has been queued for q.flushAge,
		// not when it has been q.flushAge since the last flush.
		return true
	default:
		return false
	}
}

func (q *batchingQueue) stop() {
	close(q.stopCh)
	q.workers.Wait()
}

func (q *batchingQueue) run() {
	defer q.workers.Done()

	flush := time.NewTicker(max(500*time.Millisecond, q.flushAge/2))
	defer flush.Stop()

	for {
		select {
		case <-q.stopCh:
			return
		case <-flush.C:
			q.currentMtx.Lock()
			// Attempt to flush to the queue if the oldest item in the current
			// batch is longer than q.flushAge. Ignore failures trying to flush
			// here since submit will reject new items once the current batch gets
			// too large - it's not dangerous if we can't flush here.
			if len(q.current) > 0 && time.Since(q.currentAge) > q.flushAge {
				_ = q.tryFlushLocked()
			}
			q.currentMtx.Unlock()
		}
	}
}

func (q *batchingQueue) worker() {
	defer q.workers.Done()

	for {
		select {
		case <-q.stopCh:
			return
		case items := <-q.queueCh:
			sizes := make([]int, len(items))
			for i, item := range items {
				sizes[i] = len(item.Value)
			}

			start := time.Now()
			res, err := q.client.SetMulti(items, q.serverBatch)

			q.resHandler.handle(batchDetails{
				duration: time.Since(start),
				sizes:    sizes,
				res:      res,
				err:      err,
			})
		}
	}
}

type instrumentedResultHandler struct {
	metrics *clientMetrics
	logger  log.Logger
}

func newInstrumentedResultHandler(metrics *clientMetrics, logger log.Logger) *instrumentedResultHandler {
	return &instrumentedResultHandler{metrics: metrics, logger: logger}
}

func (i *instrumentedResultHandler) handle(details batchDetails) {
	i.metrics.duration.WithLabelValues(opSetMulti).Observe(details.duration.Seconds())

	// Note that we're only counting a SetMulti call as a single operation so that the
	// number makes sense alongside the duration we record. We track the number of items
	// that we set in the separate "items" metric.
	i.metrics.operations.WithLabelValues(opSetMulti).Inc()
	i.metrics.items.WithLabelValues(opSetMulti).Add(float64(len(details.sizes)))

	for _, size := range details.sizes {
		i.metrics.dataSize.WithLabelValues(opSetMulti).Observe(float64(size))
	}

	if details.res.Rejected > 0 {
		i.metrics.failures.WithLabelValues(opSetMulti, reasonMalformedKey).Add(float64(details.res.Rejected))
	}

	if details.res.NotStored > 0 {
		i.metrics.failures.WithLabelValues(opSetMulti, reasonNotStored).Add(float64(details.res.NotStored))
	}

	if details.res.ServerErrors > 0 {
		i.metrics.failures.WithLabelValues(opSetMulti, reasonServerError).Add(float64(details.res.ServerErrors))
	}

	// The SetMulti call returns errors when items have malformed keys or shard keys which
	// we already count above ("rejected"). Only track "failures" when we have an error and
	// have items that are unaccounted for.
	if details.err != nil && details.res.Failed > 0 {
		reason := errorReason(details.err)
		lvl := level.DebugValue()
		if reason == reasonOther {
			lvl = level.WarnValue()
		}

		logger := log.WithPrefix(i.logger, level.Key(), lvl)
		_ = logger.Log(
			"msg", "failed to store some or all items to cache",
			"operation", opSetMulti,
			"numItems", len(details.sizes),
			"numFailures", details.res.Failed,
			"err", details.err,
		)

		i.metrics.failures.WithLabelValues(opSetMulti, reason).Add(float64(details.res.Failed))
	}
}
