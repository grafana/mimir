// SPDX-License-Identifier: AGPL-3.0-only

package types

import (
	"errors"
	"fmt"
	"sort"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/prometheus/prometheus/promql"

	"github.com/grafana/mimir/pkg/util/limiter"
	"github.com/grafana/mimir/pkg/util/math"
	"github.com/grafana/mimir/pkg/util/pool"
)

// FPointRingBuffer and HPointRingBuffer are nearly identical, but exist for each
// specific point type.
// The code is duplicated due to the cost of indirection in golang.
// The tests are combined to ensure consistency. We may wish to consider codegen
// or similar in the future if we end up with more data types etc.
// (see: https://github.com/grafana/mimir/pull/8508#discussion_r1654668995)

type FPointRingBuffer struct {
	memoryConsumptionTracker *limiter.MemoryConsumptionTracker
	points                   []promql.FPoint
	pointsIndexMask          int // Bitmask used to calculate indices into points efficiently. Computing modulo is relatively expensive, but points is always sized as a power of two, so we can a bitmask to calculate remainders cheaply.
	firstIndex               int // Index into 'points' of first point in this buffer.
	size                     int // Number of points in this buffer.
	generation               int // Incremented when views of this buffer are invalidated.

	// startTimestamps stores each point's start timestamp at the corresponding index in points.
	// A value of 0 means unknown. The slice stays nil until the first non-zero start timestamp is appended.
	// Once allocated, it has the same length as points.
	startTimestamps []int64
}

func NewFPointRingBuffer(memoryConsumptionTracker *limiter.MemoryConsumptionTracker) *FPointRingBuffer {
	return &FPointRingBuffer{memoryConsumptionTracker: memoryConsumptionTracker}
}

// resizeIfRequired resizes the underlying buffer if required to hold additionalPoints and returns
// an error if the buffer could not be resized.
func (b *FPointRingBuffer) resizeIfRequired(additionalPoints int, appendingAtStart bool) error {
	newRequestedSize := b.size + additionalPoints

	if newRequestedSize <= len(b.points) {
		return nil
	}

	newSize := math.NextPowerTwo(newRequestedSize)

	// We create a new slice, and we will copy the elements from the current slice to the new slice
	newSlice, err := getFPointSliceForRingBuffer(newSize, b.memoryConsumptionTracker)
	if err != nil {
		return err
	}

	if !pool.IsPowerOfTwo(cap(newSlice)) {
		// We rely on the capacity being a power of two for the pointsIndexMask optimisation below.
		// If we can guarantee that newSlice has a capacity that is a power of two in the future, then we can drop this check.
		// Note that the capacity of newSlice is guaranteed to be at least 2 due to the implementation in math.NextPowerTwo()
		return fmt.Errorf("pool returned slice of capacity %v (requested %v), but wanted a power of two", cap(newSlice), newSize)
	}

	newSlice = newSlice[:cap(newSlice)]

	var newStartTimestamps []int64
	if b.startTimestamps != nil {
		newStartTimestamps, err = getStartTimestampSliceForRingBuffer(len(newSlice), b.memoryConsumptionTracker)
		if err != nil {
			// Only let a copy of the slice header escape on error, so successful resizes don't allocate one.
			sliceToRelease := newSlice
			putFPointSliceForRingBuffer(&sliceToRelease, b.memoryConsumptionTracker)
			return err
		}

		newStartTimestamps = newStartTimestamps[:len(newSlice)]
	}

	pointsAtEnd := len(b.points) - b.firstIndex

	headOffset := 0
	newFirstIndex := 0

	// If we are appending to the start of the buffer, we offset our copy by the number of points being prepended.
	// This ensures that once the insert has completed the firstIndex will be 0
	if appendingAtStart {
		headOffset += additionalPoints
		pointsAtEnd += additionalPoints
		newFirstIndex += additionalPoints
	}

	copy(newSlice[headOffset:], b.points[b.firstIndex:])
	copy(newSlice[pointsAtEnd:], b.points[:(b.firstIndex+b.size)&b.pointsIndexMask])

	if newStartTimestamps != nil {
		copy(newStartTimestamps[headOffset:], b.startTimestamps[b.firstIndex:])
		copy(newStartTimestamps[pointsAtEnd:], b.startTimestamps[:(b.firstIndex+b.size)&b.pointsIndexMask])

		putStartTimestampSliceForRingBuffer(&b.startTimestamps, b.memoryConsumptionTracker)
		b.startTimestamps = newStartTimestamps
	}

	b.firstIndex = newFirstIndex

	putFPointSliceForRingBuffer(&b.points, b.memoryConsumptionTracker)
	b.points = newSlice
	b.pointsIndexMask = cap(newSlice) - 1
	b.generation++

	return nil
}

// allocateStartTimestamps creates the start timestamp slice for this buffer, with a start timestamp of 0 (unknown)
// for every point already in the buffer.
func (b *FPointRingBuffer) allocateStartTimestamps() error {
	startTimestamps, err := getStartTimestampSliceForRingBuffer(len(b.points), b.memoryConsumptionTracker)
	if err != nil {
		return err
	}

	b.startTimestamps = startTimestamps[:len(b.points)]
	clear(b.startTimestamps)

	return nil
}

// releaseStartTimestamps returns this buffer's start timestamp slice to the pool, if it has one.
func (b *FPointRingBuffer) releaseStartTimestamps() {
	if b.startTimestamps == nil {
		return
	}

	putStartTimestampSliceForRingBuffer(&b.startTimestamps, b.memoryConsumptionTracker)
	b.startTimestamps = nil
}

// DiscardPointsAtOrBefore discards all points in this buffer with timestamp less than or equal to the given timestamp.
// Note that the actual underlying points buffer is not reduced in size.
func (b *FPointRingBuffer) DiscardPointsAtOrBefore(t int64) {
	for b.size > 0 && b.points[b.firstIndex].T <= t {
		b.generation++
		b.firstIndex++
		b.size--

		if b.firstIndex >= len(b.points) {
			b.firstIndex = 0
		}
	}

	if b.size == 0 {
		b.firstIndex = 0
	}
}

// RemoveLast will remove the last point from the buffer.
// It is safe to call this function on an empty buffer.
func (b *FPointRingBuffer) RemoveLast() {
	if b.size > 0 {
		b.generation++
		b.size--
	}
}

func (b *FPointRingBuffer) RemoveFirst() {
	if b.size > 0 {
		b.generation++
		b.firstIndex++
		b.size--

		if b.firstIndex >= len(b.points) {
			b.firstIndex = 0
		}
	}
}

// ReplaceLast will replace the last point in the buffer with the given point.
// An error will be returned if the buffer is empty.
// It is the responsibility of the caller to ensure that replacing the point maintains chronological order of the buffer.
func (b *FPointRingBuffer) ReplaceLast(point promql.FPoint) error {
	if b.size == 0 {
		return errors.New("unable to replace point to the tail of the buffer - current buffer is empty")
	}

	// No generation change since we aren't changing the buffer size.
	position := b.size - 1
	index := (b.firstIndex + position) & b.pointsIndexMask
	b.points[index] = point

	if b.startTimestamps != nil {
		// The new point's start timestamp is unknown.
		b.startTimestamps[index] = 0
	}

	return nil
}

// ReplaceFirst will replace the first point in the buffer with the given point.
// An error will be returned if the buffer is empty.
// It is the responsibility of the caller to ensure that replacing the point maintains chronological order of the buffer.
func (b *FPointRingBuffer) ReplaceFirst(point promql.FPoint) error {
	if b.size == 0 {
		return errors.New("unable to replace point to the head of the buffer - current buffer is empty")
	}

	// No generation change since we aren't changing the buffer size.
	b.points[b.firstIndex] = point

	if b.startTimestamps != nil {
		// The new point's start timestamp is unknown.
		b.startTimestamps[b.firstIndex] = 0
	}

	return nil
}

// AppendAtStart will insert the given point into the head of this buffer, expanding if required.
// Subsequently, calling PointAt(0) will return this point. It is the responsibility of the caller
// to ensure that inserting this point maintains chronological order of the buffer.
func (b *FPointRingBuffer) AppendAtStart(point promql.FPoint) error {
	if err := b.resizeIfRequired(1, true); err != nil {
		return err
	}

	// Explicitly increase the generation here even if the underlying buffer was not
	// resized since appending at the start of the buffer changes what the "first" item
	// in the buffer and views are.
	b.generation++
	b.firstIndex = (b.firstIndex - 1) & b.pointsIndexMask
	b.points[b.firstIndex] = point

	if b.startTimestamps != nil {
		// This point's start timestamp is unknown.
		b.startTimestamps[b.firstIndex] = 0
	}

	b.size++

	return nil
}

// Append adds p to this buffer, expanding it if required.
// It is the responsibility of the caller to ensure that inserting this point maintains chronological order of the buffer.
func (b *FPointRingBuffer) Append(p promql.FPoint) error {
	// resizeIfRequired increases the generation if the slice was resized.
	if err := b.resizeIfRequired(1, false); err != nil {
		return err
	}

	nextIndex := (b.firstIndex + b.size) & b.pointsIndexMask
	b.points[nextIndex] = p

	if b.startTimestamps != nil {
		// This point's start timestamp is unknown. Clear the start timestamp of the point that was previously at this index.
		b.startTimestamps[nextIndex] = 0
	}

	b.size++
	return nil
}

// AppendWithStartTimestamp adds p to this buffer with start timestamp st, expanding it if required.
// A start timestamp of 0 means unknown.
//
// The buffer starts storing start timestamps on the first non-zero value, so series without them use no extra memory.
//
// The caller must ensure that appending p preserves the buffer's chronological order.
func (b *FPointRingBuffer) AppendWithStartTimestamp(p promql.FPoint, st int64) error {
	// resizeIfRequired increases the generation if the slice was resized.
	if err := b.resizeIfRequired(1, false); err != nil {
		return err
	}

	if st != 0 && b.startTimestamps == nil {
		if err := b.allocateStartTimestamps(); err != nil {
			return err
		}
	}

	nextIndex := (b.firstIndex + b.size) & b.pointsIndexMask
	b.points[nextIndex] = p

	if b.startTimestamps != nil {
		b.startTimestamps[nextIndex] = st
	}

	b.size++
	return nil
}

// AppendSlice will append all the given points to the buffer.
//
// It is more efficient to call this for a collection of points then to call Append()
// for each individual point. In this function the underlying buffer will only be grown once based
// off the given slice length.
//
// It is the caller's responsibility to ensure that the given points are in chronological order
// and that the points chronologically follow any existing points in the buffer.
func (b *FPointRingBuffer) AppendSlice(points []promql.FPoint) error {
	if len(points) == 0 {
		return nil
	}

	// resizeIfRequired increases the generation if the slice was resized.
	if err := b.resizeIfRequired(len(points), false); err != nil {
		return err
	}

	if b.startTimestamps == nil {
		for _, pt := range points {
			nextIndex := (b.firstIndex + b.size) & b.pointsIndexMask
			b.points[nextIndex] = pt
			b.size++
		}
		return nil
	}

	for _, pt := range points {
		nextIndex := (b.firstIndex + b.size) & b.pointsIndexMask
		b.points[nextIndex] = pt
		b.startTimestamps[nextIndex] = 0
		b.size++
	}

	return nil
}

// EmptyView returns an empty view associated with this buffer that is marked as dirty. This
// view cannot be used directly and instead must be recreated (using "existing") before being
// used by a caller. This differs from creating an empty FPointRingBufferView directly since
// this instance will be "dirty" while the struct created directly is not.
func (b *FPointRingBuffer) EmptyView() *FPointRingBufferView {
	return &FPointRingBufferView{
		buffer:     b,
		generation: -1,
	}
}

// ViewUntilSearchingForwards returns a view into this buffer, including only points with timestamps less than or equal to maxT.
// ViewUntilSearchingForwards examines the points in the buffer starting from the front of the buffer, so is preferred over
// ViewUntilSearchingBackwards if it is expected that there are many points with timestamp greater than maxT, and few points with
// earlier timestamps.
// existing is an existing view instance for this buffer that is reused if provided. It can be nil.
// The returned view is no longer valid if the buffer is modified in a way that causes FPointRingBufferView.IsDirty() to return true.
func (b *FPointRingBuffer) ViewUntilSearchingForwards(maxT int64, existing *FPointRingBufferView) *FPointRingBufferView {
	if existing == nil {
		existing = &FPointRingBufferView{buffer: b}
	}

	size := 0

	for size < b.size && b.PointAt(size).T <= maxT {
		size++
	}

	existing.generation = b.generation
	existing.offset = 0
	existing.size = size
	return existing
}

// ViewAll returns a view which includes all points in the ring buffer.
// The returned view is no longer valid if the buffer is modified in a way that causes FPointRingBufferView.IsDirty() to return true.
func (b *FPointRingBuffer) ViewAll(existing *FPointRingBufferView) *FPointRingBufferView {
	if existing == nil {
		existing = &FPointRingBufferView{buffer: b}
	}

	existing.generation = b.generation
	existing.offset = 0
	existing.size = b.size
	return existing
}

// ViewUntilSearchingBackwards is like ViewUntilSearchingForwards, except it examines the points from the end of the buffer, so
// is preferred over ViewUntilSearchingForwards if it is expected that only a few of the points will have timestamp greater than maxT.
// The returned view is no longer valid if the buffer is modified in a way that causes FPointRingBufferView.IsDirty() to return true.
func (b *FPointRingBuffer) ViewUntilSearchingBackwards(maxT int64, existing *FPointRingBufferView) *FPointRingBufferView {
	if existing == nil {
		existing = &FPointRingBufferView{buffer: b}
	}

	nextPositionToCheck := b.size - 1

	for nextPositionToCheck >= 0 && b.PointAt(nextPositionToCheck).T > maxT {
		nextPositionToCheck--
	}

	existing.generation = b.generation
	existing.offset = 0
	existing.size = nextPositionToCheck + 1
	return existing
}

// ViewBetweenSearchingBackwards returns a view into this buffer including only points with timestamps
// greater than minT and less than or equal to maxT. The method panics if minT is greater than maxT.
// The returned view is no longer valid if the buffer is modified in a way that causes FPointRingBufferView.IsDirty() to return true.
func (b *FPointRingBuffer) ViewBetweenSearchingBackwards(minT, maxT int64, existing *FPointRingBufferView) *FPointRingBufferView {
	if existing == nil {
		existing = &FPointRingBufferView{buffer: b}
	}

	if minT > maxT {
		assert.Unreachable("attempted to create an FPointRingBufferView with minT > maxT", map[string]any{
			"min_t": minT,
			"max_t": maxT,
		})
		panic(fmt.Sprintf("attempted to create an FPointRingBufferView with minT(%d) > maxT(%d) (this is a bug)", minT, maxT))
	}

	existing.generation = b.generation

	// If the buffer is empty or min time is beyond the last point in this buffer,
	// return a zero-sized view since there are no points or no matching points.
	if b.size == 0 || b.Last().T < minT {
		existing.offset = 0
		existing.size = 0
		return existing
	}

	var start int
	for start = b.size - 1; start >= 0; start-- {
		if b.PointAt(start).T <= minT {
			break
		}
	}

	var end int
	for end = b.size - 1; end >= 0; end-- {
		if b.PointAt(end).T <= maxT {
			break
		}
	}

	existing.offset = start + 1
	existing.size = end - start

	return existing
}

// PointAt returns the point at index 'position'.
// Note that it is the caller's responsibility to have checked that the buffer size is greater than the given position.
func (b *FPointRingBuffer) PointAt(position int) promql.FPoint {
	return b.points[(b.firstIndex+position)&b.pointsIndexMask]
}

// StartTimestampAt returns the start timestamp of the point at position, or 0 if it is unknown.
// The caller must check that position is within the buffer's bounds.
func (b *FPointRingBuffer) StartTimestampAt(position int) int64 {
	if b.startTimestamps == nil {
		return 0
	}

	return b.startTimestamps[(b.firstIndex+position)&b.pointsIndexMask]
}

// Last returns the last point in the buffer.
// Note that it is the caller's responsibility to have checked that the buffer size is not empty.
func (b *FPointRingBuffer) Last() promql.FPoint {
	return b.PointAt(b.size - 1)
}

// Count returns the current number of points in the buffer.
func (b *FPointRingBuffer) Count() int {
	return b.size
}

// CountUntil returns the number of samples in this buffer with timestamp up to and including maxT.
func (b *FPointRingBuffer) CountUntil(maxT int64) int {
	count := b.size

	for count > 0 && b.PointAt(count-1).T > maxT {
		count--
	}

	return count
}

// CountBetween returns the number of samples in this buffer with timestamp after minT and up to and including maxT.
func (b *FPointRingBuffer) CountBetween(minT, maxT int64) int {
	// Few points are usually after maxT, so CountUntil searching backwards from the end is cheap.
	countToMaxT := b.CountUntil(maxT)

	// Many points can be at or before minT: for example, the per-step query stats count only the points
	// added since the previous step, so for a long range almost every point in the buffer is before minT.
	// Points are sorted by timestamp, so use a binary search rather than a linear scan from the start.
	countAtOrBeforeMinT := sort.Search(countToMaxT, func(i int) bool { return b.PointAt(i).T > minT })

	return countToMaxT - countAtOrBeforeMinT
}

// Reset clears the contents of this buffer, but retains the underlying point and start timestamp slices for future reuse.
func (b *FPointRingBuffer) Reset() {
	b.generation++
	b.firstIndex = 0
	b.size = 0
}

// Release clears the contents of this buffer and releases the underlying point and start timestamp slices.
// The buffer can be used again and will acquire new slices when required.
func (b *FPointRingBuffer) Release() {
	b.Reset()
	putFPointSliceForRingBuffer(&b.points, b.memoryConsumptionTracker)
	b.points = nil
	b.releaseStartTimestamps()
}

// Use replaces the contents of this buffer with s.
// The points in s must be in time order, not contain duplicate timestamps and start at index 0.
// s will be modified in place when the buffer is modified, and callers should not modify s after passing it off to the ring buffer via Use.
// s will be returned to the pool when Close is called, Use is called again, or the buffer needs to expand, so callers
// should not return s to the pool themselves.
// s must have a capacity that is a power of two.
// The points in s have no start timestamps, so Use releases any start timestamps this buffer has.
func (b *FPointRingBuffer) Use(s []promql.FPoint) error {
	if !pool.IsPowerOfTwo(cap(s)) {
		// We rely on the capacity being a power of two for the pointsIndexMask optimisation below.
		return fmt.Errorf("slice capacity must be a power of two, but is %v", cap(s))
	}

	putFPointSliceForRingBuffer(&b.points, b.memoryConsumptionTracker)
	b.releaseStartTimestamps()

	b.generation++
	b.points = s[:cap(s)]
	b.firstIndex = 0
	b.size = len(s)
	b.pointsIndexMask = cap(s) - 1
	return nil
}

// Close releases any resources associated with this buffer.
func (b *FPointRingBuffer) Close() {
	putFPointSliceForRingBuffer(&b.points, b.memoryConsumptionTracker)
	b.points = nil
	b.releaseStartTimestamps()
}

type FPointRingBufferView struct {
	buffer     *FPointRingBuffer
	offset     int // Offset from buffer's firstIndex where this view starts
	size       int
	generation int // Generation of the buffer when this view was created
}

// IsDirty returns true if this view is associated with a buffer and the buffer
// has been modified in a way that invalidates the view. Not all changes to the
// buffer invalidate the view. When it is the case that the view has been
// invalidated, the view must be recreated before being used by callers.
func (v *FPointRingBufferView) IsDirty() bool {
	if v.buffer == nil {
		return false
	}

	return v.generation != v.buffer.generation
}

// UnsafePoints returns slices of the points in this buffer view.
// Either or both slice could be empty.
// Callers must not modify the values in the returned slices nor return them to a pool.
// Calling UnsafePoints is more efficient than calling CopyPoints, as CopyPoints will create a new slice and copy all
// points into the slice, whereas UnsafePoints returns a view into the internal state of the buffer.
// The returned slices are no longer valid if this buffer is modified (eg. a point is added, or the buffer is reset or closed).
//
// FIXME: the fact we have to expose this is a bit gross, but the overhead of calling a function with ForEach is terrible.
// Perhaps we can use range-over function iterators (https://go.dev/wiki/RangefuncExperiment) once this is not experimental?
func (v *FPointRingBufferView) UnsafePoints() (head []promql.FPoint, tail []promql.FPoint) {
	if v.size == 0 {
		return nil, nil
	}

	startIndex := (v.buffer.firstIndex + v.offset) & v.buffer.pointsIndexMask
	endOfHeadSegment := startIndex + v.size

	if endOfHeadSegment > len(v.buffer.points) {
		// Need to wrap around.
		endOfTailSegment := endOfHeadSegment - len(v.buffer.points)
		endOfHeadSegment = len(v.buffer.points)
		return v.buffer.points[startIndex:endOfHeadSegment], v.buffer.points[0:endOfTailSegment]
	}

	return v.buffer.points[startIndex:endOfHeadSegment], nil
}

// HasStartTimestamps returns true if this view's buffer stores start timestamps.
//
// Storage is allocated when the first non-zero start timestamp is appended.
// If this returns false, every point in the view has an unknown start timestamp (0).
// If this returns true, some or all start timestamps may still be 0.
func (v *FPointRingBufferView) HasStartTimestamps() bool {
	return v.buffer != nil && v.buffer.startTimestamps != nil
}

// UnsafeStartTimestamps returns start timestamp slices for the points in this view.
// The head and tail slices match the corresponding slices from UnsafePoints, with one start timestamp per point.
// A value of 0 means unknown. Both slices are nil if HasStartTimestamps returns false.
//
// As with UnsafePoints, callers must not modify the returned slices or return them to a pool.
// The slices become invalid when the buffer is modified.
func (v *FPointRingBufferView) UnsafeStartTimestamps() (head []int64, tail []int64) {
	// This repeats UnsafePoints' indexing to keep both sets of slices aligned. A shared helper made
	// UnsafePoints too expensive to inline.
	// Check the size before accessing v.buffer, since an empty view may have no buffer.
	if v.size == 0 || v.buffer.startTimestamps == nil {
		return nil, nil
	}

	startTimestamps := v.buffer.startTimestamps
	startIndex := (v.buffer.firstIndex + v.offset) & v.buffer.pointsIndexMask
	endOfHeadSegment := startIndex + v.size

	if endOfHeadSegment > len(startTimestamps) {
		// Need to wrap around.
		endOfTailSegment := endOfHeadSegment - len(startTimestamps)
		endOfHeadSegment = len(startTimestamps)
		return startTimestamps[startIndex:endOfHeadSegment], startTimestamps[0:endOfTailSegment]
	}

	return startTimestamps[startIndex:endOfHeadSegment], nil
}

// CopyPoints returns a single slice of the points in this buffer view.
// Callers may modify the values in the returned slice, and should return the slice to the pool by calling
// PutFPointSlice when it is no longer needed.
// Calling UnsafePoints is more efficient than calling CopyPoints, as CopyPoints will create a new slice and copy all
// points into the slice, whereas UnsafePoints returns a view into the internal state of this buffer.
func (v *FPointRingBufferView) CopyPoints() ([]promql.FPoint, error) {
	if v.size == 0 {
		return nil, nil
	}

	head, tail := v.UnsafePoints()
	combined, err := getFPointSliceForRingBuffer(len(head)+len(tail), v.buffer.memoryConsumptionTracker)
	if err != nil {
		return nil, err
	}

	combined = append(combined, head...)
	combined = append(combined, tail...)

	return combined, nil
}

// ForEach calls f for each point in this buffer view.
func (v *FPointRingBufferView) ForEach(f func(p promql.FPoint)) {
	for i := 0; i < v.size; i++ {
		f(v.PointAt(i))
	}
}

// First returns the first point in this ring buffer view.
// It panics if the buffer is empty.
func (v *FPointRingBufferView) First() promql.FPoint {
	if v.size == 0 {
		panic("Can't get first element of empty buffer")
	}

	return v.PointAt(0)
}

// Last returns the last point in this ring buffer view.
// It returns false if the view is empty.
func (v *FPointRingBufferView) Last() (promql.FPoint, bool) {
	if v.size == 0 {
		return promql.FPoint{}, false
	}

	return v.PointAt(v.size - 1), true
}

// Count returns the number of points in this ring buffer view.
func (v *FPointRingBufferView) Count() int {
	return v.size
}

// Any returns true if this ring buffer view contains any points.
func (v *FPointRingBufferView) Any() bool {
	return v.size != 0
}

// PointAt returns the point at index i in this ring buffer view.
// It panics if i is outside the range of points in this view.
func (v *FPointRingBufferView) PointAt(i int) promql.FPoint {
	if i >= v.size {
		panic(fmt.Sprintf("PointAt(): out of range, requested index %v but have length %v", i, v.size))
	}

	return v.buffer.PointAt(v.offset + i)
}

// StartTimestampAt returns the start timestamp of the point at index i in this ring buffer view, or 0 if it is unknown.
// It panics if the index is outside the range of points in this view.
func (v *FPointRingBufferView) StartTimestampAt(i int) int64 {
	if i >= v.size {
		panic("FPointRingBufferView.StartTimestampAt(): index out of range")
	}

	return v.buffer.StartTimestampAt(v.offset + i)
}

// Clone returns a clone of this view and its underlying ring buffer.
// The caller is responsible for closing the returned ring buffer when it is no longer needed.
// The clone preserves this view's start timestamps. Its buffer only allocates start timestamp storage
// if the original buffer has it.
func (v *FPointRingBufferView) Clone() (*FPointRingBufferView, *FPointRingBuffer, error) {
	if v.size == 0 {
		return &FPointRingBufferView{}, nil, nil
	}

	points, err := v.CopyPoints()
	if err != nil {
		return nil, nil, err
	}

	buffer := NewFPointRingBuffer(v.buffer.memoryConsumptionTracker)
	if err := buffer.Use(points); err != nil {
		return nil, nil, err
	}

	if v.HasStartTimestamps() {
		if err := buffer.allocateStartTimestamps(); err != nil {
			buffer.Close()
			return nil, nil, err
		}

		// Use put the points at index 0 onwards, so copy the start timestamps to the same indices.
		head, tail := v.UnsafeStartTimestamps()
		n := copy(buffer.startTimestamps, head)
		copy(buffer.startTimestamps[n:], tail)
	}

	// Ensure that the newly created buffer (and hence view) has the same generation
	// as this view so they will compare as equal to this view (some tests rely on this).
	buffer.generation = v.generation
	view := buffer.ViewAll(nil)

	return view, buffer, nil
}

// These hooks exist so we can override them during unit tests.
var getFPointSliceForRingBuffer = FPointSlicePool.Get
var putFPointSliceForRingBuffer = FPointSlicePool.Put
var getStartTimestampSliceForRingBuffer = StartTimestampSlicePool.Get
var putStartTimestampSliceForRingBuffer = StartTimestampSlicePool.Put
