// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"math"
	"sync/atomic"
)

// A series' span is the times of its first and last samples, each as the step of its table's range it is in, which the
// tenant's table of a cold block keeps for the series selects decoded. Merges fold the blocks of the series that left
// the head last into one with hours of older ones, whose range then reaches the present: a select of the last minutes
// took every series of its metric there, which mostly ended hours before, and decoded each one's chunk list to find out.
// A step is 16 bits, so a series' span is 4 bytes: a step of the hours a block spans is about a second.

// maxSpanStep is the last step of a table's range: a span holds its last step plus one, so that one that is zero is of a
// series no select decoded yet.
const maxSpanStep = math.MaxUint16 - 1

type spanVerdict uint8

const (
	// No select decoded the series yet.
	spanUnknown spanVerdict = iota
	// The series has no chunk in the range.
	spanOutside
	// The series has a chunk in the range: the one of its first sample or of its last is in it.
	spanInside
	// The series' samples are before and after the range, which its chunks say whether it has any in.
	spanAcross
)

// spanRange is a select's range as steps of a table's range: a series whose last step is before start ended before the
// range, and one whose first step is after end started after it. Start is -1 when the range starts before the table's,
// and end is after the last step when it ends after it, so every series is after start and before end.
type spanRange struct{ start, end int32 }

// coldSpans is the spans of the series of a tenant's table of a cold block, with the table's range.
type coldSpans struct {
	minTime, maxTime int64
	// A time's step is its offset from minTime shifted right by shift.
	shift uint8
	spans []atomic.Uint32
}

// seriesSpans returns the spans of the table's series, which selects find out and keep.
func (t *coldTenantIndex) seriesSpans() *coldSpans {
	if spans := t.spans.Load(); spans != nil {
		return spans
	}
	spans := &coldSpans{minTime: t.minTime, maxTime: t.maxTime, spans: make([]atomic.Uint32, t.seriesCount)}
	if t.minTime <= t.maxTime {
		// In unsigned arithmetic, as a table's range may be wider than an int64's.
		width := uint64(t.maxTime) - uint64(t.minTime)
		for width>>spans.shift > maxSpanStep {
			spans.shift++
		}
	}
	// Selects that make them at once keep the first's.
	if !t.spans.CompareAndSwap(nil, spans) {
		return t.spans.Load()
	}
	return spans
}

// step is the step of the table's range that a time of it is in.
func (s *coldSpans) step(ts int64) int32 {
	return int32((uint64(ts) - uint64(s.minTime)) >> s.shift)
}

// rangeOf returns [start, end] as steps of the table's range. A step holds many times, so a series whose last step is
// start's may have ended before start, and one whose first step is end's may have started after end: the comparisons
// are strict where they say a series is in the range, which its chunks are left to say when they aren't.
func (s *coldSpans) rangeOf(start, end int64) spanRange {
	r := spanRange{start: -1, end: maxSpanStep + 1}
	if start > s.minTime {
		r.start = s.step(min(start, s.maxTime))
	}
	if end < s.maxTime {
		r.end = s.step(max(end, s.minTime))
	}
	return r
}

// of returns the span of the series at index, zero when no select found it out yet.
func (s *coldSpans) of(index uint32) uint32 {
	return s.spans[index].Load()
}

// keep keeps the span of the series at index, whose samples are from minTime to maxTime.
func (s *coldSpans) keep(index uint32, minTime, maxTime int64) {
	// A series without chunks has nothing to keep, and one outside its table's range would be a corrupt block.
	if minTime > maxTime || minTime < s.minTime || maxTime > s.maxTime {
		return
	}
	s.spans[index].Store(uint32(s.step(minTime))<<16 | uint32(s.step(maxTime)+1))
}

// verdict tells from a series' span whether it has chunks in the range.
func (r spanRange) verdict(span uint32) spanVerdict {
	if span == 0 {
		return spanUnknown
	}
	first, last := int32(span>>16), int32(span&math.MaxUint16)-1
	switch {
	case last < r.start || first > r.end:
		return spanOutside
	case r.start < last && last < r.end, r.start < first && first < r.end:
		return spanInside
	}
	return spanAcross
}

// hasData reports whether the series at index, which series is, has a chunk in [start, end], with verdict its span's
// on the range: from its chunks when the span doesn't tell. A series without a span keeps the one its chunks say when
// none is in the range, as they are then all decoded: one with a chunk in the range is decoded up to it only, like
// coldSeries.hasData does, as its labels may reject it, and a select that takes its chunks keeps its span.
func (s *coldSpans) hasData(verdict spanVerdict, index uint32, series *coldSeries, start, end int64) bool {
	switch verdict {
	case spanOutside:
		return false
	case spanInside:
		return true
	case spanAcross:
		return series.hasData(start, end)
	}
	minTime, maxTime, overlaps := series.firstData(start, end)
	if !overlaps {
		s.keep(index, minTime, maxTime)
	}
	return overlaps
}

// firstData reports whether the series has a chunk in [start, end], and when it doesn't, the times of its first and
// last samples.
func (s *coldSeries) firstData(start, end int64) (minTime, maxTime int64, overlaps bool) {
	minTime, maxTime = math.MaxInt64, math.MinInt64
	it := s.chunkIter()
	for chunk, more := it.next(); more; chunk, more = it.next() {
		if chunk.MinTime <= end && chunk.MaxTime >= start {
			return 0, 0, true
		}
		minTime, maxTime = min(minTime, chunk.MinTime), max(maxTime, chunk.MaxTime)
	}
	return minTime, maxTime, false
}
