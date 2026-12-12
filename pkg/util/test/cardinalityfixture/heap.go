// SPDX-License-Identifier: AGPL-3.0-only

package cardinalityfixture

import (
	"runtime"
	"runtime/metrics"
	"sync"
	"time"
)

// HeapSampler records the peak of the heap's object bytes (live and not yet collected) while it runs.
type HeapSampler struct {
	stop chan struct{}
	wg   sync.WaitGroup
	peak uint64
}

const heapObjects = "/memory/classes/heap/objects:bytes"

// HeapObjects returns the heap's object bytes now.
func HeapObjects() uint64 {
	s := []metrics.Sample{{Name: heapObjects}}
	metrics.Read(s)
	return s[0].Value.Uint64()
}

// HeapAllocated returns the bytes allocated on the heap since the process started.
func HeapAllocated() uint64 {
	s := []metrics.Sample{{Name: "/gc/heap/allocs:bytes"}}
	metrics.Read(s)
	return s[0].Value.Uint64()
}

// LiveHeap runs a GC and returns the heap's object bytes, which are then all live.
func LiveHeap() uint64 {
	runtime.GC()
	return HeapObjects()
}

// StartHeapSampler samples the heap every interval until Stop.
func StartHeapSampler(interval time.Duration) *HeapSampler {
	h := &HeapSampler{stop: make(chan struct{}), peak: HeapObjects()}
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-h.stop:
				return
			case <-t.C:
				h.peak = max(h.peak, HeapObjects())
			}
		}
	}()
	return h
}

// Stop stops sampling and returns the peak.
func (h *HeapSampler) Stop() uint64 {
	close(h.stop)
	h.wg.Wait()
	return max(h.peak, HeapObjects())
}
