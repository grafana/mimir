// SPDX-License-Identifier: AGPL-3.0-only

package querier

import (
	"container/list"
	"context"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/prometheus/model/labels"

	"github.com/grafana/mimir/pkg/storage/seriesstore/store"
)

// NativeResourceLabelsCache holds the target_info labels the querier converted from native resource values, for
// lookups by reference, so that each distinct resource converts once a querier rather than once a query: for one
// series a resource, as info(up) has, that's once a series. An entry's key has the tenant, the tenant's translation
// settings, and the values' hashes. A value never changes under its hash, so an entry is never stale, only evicted, the
// least recently used first, once every tenant's entries pass maxBytes. The tenant in the key keeps one tenant's
// crafted collision from giving another tenant's series its labels.
//
// A query converting a key's values claims it, and the other queries needing it wait for that one, so that the shards
// of a query, or concurrent queries, fetch a value once.
type NativeResourceLabelsCache struct {
	maxBytes int64

	mtx      sync.Mutex
	bytes    int64
	entries  map[nativeResourceLabelsKey]*list.Element
	lru      *list.List
	inflight map[nativeResourceLabelsKey]chan struct{}

	sizeBytes, size                prometheus.Gauge
	hits, misses, evictions, added prometheus.Counter
}

// nativeResourceLabelsKey is a resource's key in the cache. A version without a description has none.
type nativeResourceLabelsKey struct {
	tenant                string
	settings              uint8
	identity, description store.ResourceHash
	hasDescription        bool
}

type nativeResourceLabelsEntry struct {
	key    nativeResourceLabelsKey
	labels labels.Labels
	size   int64
}

// nativeResourceLabelsEntryOverhead approximates an entry's bytes beyond its labels and tenant: the key's hashes, the
// list element and the map's slot.
const nativeResourceLabelsEntryOverhead = 160

func NewNativeResourceLabelsCache(maxBytes int64, reg prometheus.Registerer) *NativeResourceLabelsCache {
	return &NativeResourceLabelsCache{
		maxBytes: maxBytes,
		entries:  map[nativeResourceLabelsKey]*list.Element{},
		lru:      list.New(),
		inflight: map[nativeResourceLabelsKey]chan struct{}{},
		sizeBytes: promauto.With(reg).NewGauge(prometheus.GaugeOpts{
			Name: "cortex_querier_native_resource_labels_cache_bytes",
			Help: "Bytes of the target_info labels the querier holds, converted from native resource values for lookups by reference.",
		}),
		size: promauto.With(reg).NewGauge(prometheus.GaugeOpts{
			Name: "cortex_querier_native_resource_labels_cache_entries",
			Help: "Resources whose target_info labels the querier holds, converted from native resource values for lookups by reference.",
		}),
		hits: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "cortex_querier_native_resource_labels_cache_hits_total",
			Help: "Resources of lookups by reference whose target_info labels the querier held.",
		}),
		misses: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "cortex_querier_native_resource_labels_cache_misses_total",
			Help: "Resources of lookups by reference whose target_info labels the querier didn't hold.",
		}),
		evictions: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "cortex_querier_native_resource_labels_cache_evictions_total",
			Help: "Resources whose target_info labels the querier evicted, past the cache's bytes.",
		}),
		added: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "cortex_querier_native_resource_labels_cache_added_total",
			Help: "Resources whose target_info labels the querier converted and added.",
		}),
	}
}

// get returns key's labels, if the cache holds them, as the most recently used.
func (c *NativeResourceLabelsCache) get(key nativeResourceLabelsKey) (labels.Labels, bool) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	return c.getLocked(key)
}

func (c *NativeResourceLabelsCache) getLocked(key nativeResourceLabelsKey) (labels.Labels, bool) {
	e, ok := c.entries[key]
	if !ok {
		c.misses.Inc()
		return labels.Labels{}, false
	}
	c.hits.Inc()
	c.lru.MoveToFront(e)
	return e.Value.(*nativeResourceLabelsEntry).labels, true
}

// claim returns, of keys the cache doesn't hold, those no other query is converting, which this one now converts and
// finishes, and the channels of the others, which close once they're converted.
func (c *NativeResourceLabelsCache) claim(keys []nativeResourceLabelsKey) (claimed []nativeResourceLabelsKey, waits []<-chan struct{}) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	for _, key := range keys {
		if _, ok := c.entries[key]; ok {
			continue
		}
		if done, ok := c.inflight[key]; ok {
			waits = append(waits, done)
			continue
		}
		c.inflight[key] = make(chan struct{})
		claimed = append(claimed, key)
	}
	return claimed, waits
}

// finish adds the converted labels of claimed keys, and releases every claimed key, converted or not, to the queries
// waiting for it.
func (c *NativeResourceLabelsCache) finish(claimed []nativeResourceLabelsKey, converted map[nativeResourceLabelsKey]labels.Labels) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	for _, key := range claimed {
		if lbls, ok := converted[key]; ok {
			c.addLocked(key, lbls)
		}
		if done, ok := c.inflight[key]; ok {
			close(done)
			delete(c.inflight, key)
		}
	}
}

// addLocked holds lbls under key, evicting the least recently used past maxBytes. With maxBytes 0, it holds nothing.
func (c *NativeResourceLabelsCache) addLocked(key nativeResourceLabelsKey, lbls labels.Labels) {
	if c.maxBytes <= 0 {
		return
	}
	if e, ok := c.entries[key]; ok {
		c.lru.MoveToFront(e)
		return
	}
	entry := &nativeResourceLabelsEntry{key: key, labels: lbls, size: int64(lbls.ByteSize()) + int64(len(key.tenant)) + nativeResourceLabelsEntryOverhead}
	c.entries[key] = c.lru.PushFront(entry)
	c.bytes += entry.size
	c.added.Inc()
	for c.bytes > c.maxBytes {
		oldest := c.lru.Back()
		evicted := oldest.Value.(*nativeResourceLabelsEntry)
		c.lru.Remove(oldest)
		delete(c.entries, evicted.key)
		c.bytes -= evicted.size
		c.evictions.Inc()
	}
	c.sizeBytes.Set(float64(c.bytes))
	c.size.Set(float64(len(c.entries)))
}

// waitForNativeResourceLabels waits for the channels claim returned, or the context's end.
func waitForNativeResourceLabels(ctx context.Context, waits []<-chan struct{}) error {
	for _, done := range waits {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}
