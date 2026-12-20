// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/grafana/mimir-prometheus/blob/ffd628f20fc15cbf9ff1482cfe349c3106666a23/tsdb/index/postings_table.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Prometheus Authors.

package index

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"slices"
	"sort"
	"strings"

	"github.com/grafana/dskit/runutil"
	"github.com/prometheus/prometheus/tsdb/encoding"
	"github.com/prometheus/prometheus/tsdb/index"

	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
)

const v4TargetBatchBytes = 1 << 20 // 1 MiB

// pagedSource translates absolute TSDB offsets when the table is copied into an index-header.
type pagedSource struct {
	factory       streamencoding.DecbufFactory
	origin, local uint64
}

// read returns owned bytes that remain valid after closing the underlying reader.
func (s *pagedSource) read(ctx context.Context, off, size uint64) (_ []byte, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.local > math.MaxInt || off < s.origin || off-s.origin > math.MaxInt-s.local {
		return nil, encoding.ErrInvalidSize
	}
	local := off - s.origin + s.local
	if size > math.MaxInt-local {
		return nil, encoding.ErrInvalidSize
	}
	if reader, ok := s.factory.(interface {
		// ReadRange returns an owned copy that the factory must not reuse.
		ReadRange(context.Context, int, int) ([]byte, error)
	}); ok {
		return reader.ReadRange(ctx, int(local), int(size))
	}
	d := s.factory.NewRawDecbuf(ctx)
	defer runutil.CloseWithErrCapture(&err, &d, "read paged postings")
	if d.Err() != nil {
		return nil, d.Err()
	}
	if local > uint64(d.Len()) || size > uint64(d.Len())-local {
		return nil, encoding.ErrInvalidSize
	}
	d.ResetAt(int(local))
	b := d.Bytes(int(size))
	return b, d.Err()
}

// readInto fills dst with len(dst) bytes starting at absolute TSDB offset off without extra slice allocations.
func (s *pagedSource) readInto(ctx context.Context, dst []byte, off uint64) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(dst) == 0 {
		return nil
	}
	if s.local > math.MaxInt || off < s.origin || off-s.origin > math.MaxInt-s.local {
		return encoding.ErrInvalidSize
	}
	local := off - s.origin + s.local
	size := uint64(len(dst))
	if size > math.MaxInt-local {
		return encoding.ErrInvalidSize
	}
	if reader, ok := s.factory.(interface {
		ReadRangeInto(context.Context, []byte, int) error
	}); ok {
		return reader.ReadRangeInto(ctx, dst, int(local))
	}
	if reader, ok := s.factory.(interface {
		ReadRange(context.Context, int, int) ([]byte, error)
	}); ok {
		b, err := reader.ReadRange(ctx, int(local), int(size))
		if err != nil {
			return err
		}
		copy(dst, b)
		return nil
	}
	d := s.factory.NewRawDecbuf(ctx)
	defer runutil.CloseWithErrCapture(&err, &d, "read paged postings into buffer")
	if d.Err() != nil {
		return d.Err()
	}
	if local > uint64(d.Len()) || size > uint64(d.Len())-local {
		return encoding.ErrInvalidSize
	}
	d.ResetAt(int(local))
	d.ReadInto(dst)
	return d.Err()
}

type pagedPostingsTable struct {
	source *pagedSource
	start  uint64
	dir    *SparsePostingsDirectoryV4
}

// NewPostingsOffsetsTableV4FromDirectory constructs a V4 PostingsOffsetsTable backed by a pre-loaded
// SparsePostingsDirectoryV4 without reading PPOT0002 from disk or object storage.
func NewPostingsOffsetsTableV4FromDirectory(
	factory streamencoding.DecbufFactory,
	local, origin uint64,
	dir *SparsePostingsDirectoryV4,
) (PostingsOffsetsTable, error) {
	if dir == nil || local > math.MaxInt || origin > math.MaxInt || dir.pagesEndRelOffset > uint64(math.MaxInt)-origin {
		return nil, encoding.ErrInvalidSize
	}
	return &pagedPostingsTable{
		source: &pagedSource{factory: factory, origin: origin, local: local},
		start:  origin,
		dir:    dir,
	}, nil
}

// NewPostingsOffsetsTableV4 opens a paged directory directly from PPOT0002 and reads value pages on demand.
// origin is the original TSDB table offset; local is its offset in factory.
func NewPostingsOffsetsTableV4(ctx context.Context, factory streamencoding.DecbufFactory, local, origin, postingsStart, postingsEnd uint64) (PostingsOffsetsTable, error) {
	var size uint64
	if sized, ok := factory.(interface {
		Size(context.Context) (int, error)
	}); ok {
		n, err := sized.Size(ctx)
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, encoding.ErrInvalidSize
		}
		size = uint64(n)
	} else {
		d := factory.NewRawDecbuf(ctx)
		if d.Err() != nil {
			err := d.Err()
			_ = d.Close()
			return nil, err
		}
		size = uint64(d.Len())
		if err := d.Close(); err != nil {
			return nil, err
		}
	}
	if local > size || origin > math.MaxInt || size-local > math.MaxInt-origin || postingsStart > postingsEnd || postingsEnd != origin {
		return nil, encoding.ErrInvalidSize
	}
	source := &pagedSource{factory: factory, origin: origin, local: local}
	dir, err := buildDirectoryFromPPOT0002(ctx, source, origin, size-local+origin, postingsStart)
	if err != nil {
		return nil, err
	}
	return &pagedPostingsTable{
		source: source,
		start:  origin,
		dir:    dir,
	}, nil
}

// Directory returns the backing SparsePostingsDirectoryV4 for inspection tools.
func (r *pagedPostingsTable) Directory() *SparsePostingsDirectoryV4 {
	return r.dir
}

func (r *pagedPostingsTable) IsRemote() bool {
	_, ok := r.source.factory.(*streamencoding.BucketDecbufFactory)
	return ok
}

func (r *pagedPostingsTable) PostingsOffsetsInMemSampling() int {
	return r.dir.EffectiveSampling()
}

func (r *pagedPostingsTable) LabelNames() ([]string, error) {
	return r.dir.LabelNames(), nil
}

func (r *pagedPostingsTable) PostingsOffset(ctx context.Context, name, value string) (index.Range, bool, error) {
	if err := ctx.Err(); err != nil {
		return index.Range{}, false, err
	}
	g := r.dir.lookupGroup(name)
	if g < 0 {
		return index.Range{}, false, nil
	}
	grp := &r.dir.groups[g]
	if grp.spanCount == 0 {
		if value != r.dir.groupCommonPrefix(g) {
			return index.Range{}, false, nil
		}
		rng, err := entryRangeFromFramed(grp.firstPostingsOffset, grp.postingsEnd, r.dir.postingsEnd)
		return rng, err == nil, err
	}
	si := r.dir.valueSpan(g, value)
	if si == int(grp.spanCount) {
		return index.Range{}, false, nil
	}
	return r.lookupValueInSpan(ctx, g, si, value)
}

// PostingsBatchReader optionally resolves exact values in one pass over the candidate pages.
// Results are sorted by value and omit missing values. If unsupported, use individual lookups.
type PostingsBatchReader interface {
	PostingsOffsetsForValues(ctx context.Context, name string, values []string) (offsets []PostingListOffset, supported bool, err error)
}

func (r *pagedPostingsTable) PostingsOffsetsForValues(ctx context.Context, name string, values []string) ([]PostingListOffset, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, true, err
	}
	g := r.dir.lookupGroup(name)
	if g < 0 || len(values) == 0 {
		return nil, true, nil
	}
	if !slices.IsSorted(values) {
		values = slices.Clone(values)
		slices.Sort(values)
	}

	grp := &r.dir.groups[g]
	if grp.spanCount == 0 {
		target := r.dir.groupCommonPrefix(g)
		idx := sort.SearchStrings(values, target)
		if idx == len(values) || values[idx] != target {
			return nil, true, nil
		}
		rng, err := entryRangeFromFramed(grp.firstPostingsOffset, grp.postingsEnd, r.dir.postingsEnd)
		if err != nil {
			return nil, true, err
		}
		return []PostingListOffset{{LabelValue: values[idx], Off: rng}}, true, nil
	}

	m := int(grp.spanCount)
	result := make([]PostingListOffset, 0, len(values))
	var batch []string
	curSpan := -1

	flushSpan := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := r.lookupValuesInSpan(ctx, g, curSpan, batch, &result)
		batch = batch[:0]
		return err
	}

	for i, value := range values {
		if err := ctx.Err(); err != nil {
			return nil, true, err
		}
		if i > 0 && value == values[i-1] {
			continue
		}
		si := r.dir.valueSpan(g, value)
		if si == m {
			continue
		}
		if si != curSpan {
			if err := flushSpan(); err != nil {
				return nil, true, err
			}
			curSpan = si
		}
		batch = append(batch, value)
	}
	if err := flushSpan(); err != nil {
		return nil, true, err
	}
	return result, true, nil
}

func (r *pagedPostingsTable) LabelValuesOffsets(ctx context.Context, name, prefix string, filter func(string) bool) ([]PostingListOffset, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	g := r.dir.lookupGroup(name)
	if g < 0 {
		return nil, nil
	}
	grp := &r.dir.groups[g]
	if grp.spanCount == 0 {
		val := r.dir.groupCommonPrefix(g)
		if prefix != "" && !strings.HasPrefix(val, prefix) {
			return nil, nil
		}
		if filter != nil && !filter(val) {
			return nil, nil
		}
		rng, err := entryRangeFromFramed(grp.firstPostingsOffset, grp.postingsEnd, r.dir.postingsEnd)
		if err != nil {
			return nil, err
		}
		// Clone single-value string so store-gateway indexCache never pins stringBlob across unloads.
		return []PostingListOffset{{LabelValue: strings.Clone(val), Off: rng}}, nil
	}

	first, last := r.dir.prefixSpans(g, prefix)
	if first >= last {
		return nil, nil
	}

	filtered := prefix != "" || filter != nil
	capacity := int(grp.totalEntries)
	if filtered {
		capacity = min(capacity, 256)
	}
	result := make([]PostingListOffset, 0, capacity)

	for si := first; si < last; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		spanStartRel, spanSize := r.dir.spanPageRange(g, si)
		if spanSize > v4TargetBatchBytes {
			// Scan oversized coalesced span in <= 1 MiB sequential windows.
			done, err := r.scanSpanLabelValues(ctx, g, si, nil, prefix, filter, filtered, &result)
			if err != nil {
				return nil, err
			}
			if done {
				break
			}
			si++
			continue
		}

		// Batch consecutive contiguous spans up to 1 MiB into one read.
		batchEnd := si + 1
		batchBytes := spanSize
		for batchEnd < last {
			nextStartRel, nextSize := r.dir.spanPageRange(g, batchEnd)
			if (nextStartRel+nextSize)-spanStartRel > v4TargetBatchBytes {
				break
			}
			batchBytes = (nextStartRel + nextSize) - spanStartRel
			batchEnd++
		}
		batchData, err := r.source.read(ctx, r.start+spanStartRel, batchBytes)
		if err != nil {
			return nil, err
		}

		stopped := false
		for ; si < batchEnd; si++ {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			rel, sz := r.dir.spanPageRange(g, si)
			off := rel - spanStartRel
			done, err := r.scanSpanLabelValues(ctx, g, si, batchData[off:off+sz], prefix, filter, filtered, &result)
			if err != nil {
				return nil, err
			}
			if done {
				stopped = true
				break
			}
		}
		if stopped {
			break
		}
	}

	return result, nil
}

func (r *pagedPostingsTable) lookupValueInSpan(ctx context.Context, g, si int, target string) (index.Range, bool, error) {
	sc := newV4SpanScanner(ctx, r, g, si, nil, true)
	for sc.hasMore() {
		p, k, err := sc.nextPage()
		if err != nil {
			return index.Range{}, false, err
		}
		if p.value(p.count-1) < target {
			continue
		}
		idx := sort.Search(p.count, func(i int) bool { return p.value(i) >= target })
		if idx == p.count || p.value(idx) != target {
			return index.Range{}, false, nil
		}
		start := p.base + p.delta(idx)
		var end uint64
		if idx+1 < p.count {
			end = p.base + p.delta(idx+1)
		} else if k == sc.totalPages-1 {
			end = sc.spanPostEnd
		} else {
			// Capture start before peekNextPageBase can shift sc.buf.
			end, err = sc.peekNextPageBase()
			if err != nil {
				return index.Range{}, false, err
			}
		}
		rng, err := entryRangeFromFramed(start, end, r.dir.postingsEnd)
		return rng, err == nil, err
	}
	return index.Range{}, false, nil
}

func (r *pagedPostingsTable) lookupValuesInSpan(ctx context.Context, g, si int, targets []string, result *[]PostingListOffset) error {
	sc := newV4SpanScanner(ctx, r, g, si, nil, true)
	ti := 0
	for sc.hasMore() && ti < len(targets) {
		p, k, err := sc.nextPage()
		if err != nil {
			return err
		}
		lastVal := p.value(p.count - 1)
		for ti < len(targets) && targets[ti] <= lastVal {
			target := targets[ti]
			ti++
			idx := sort.Search(p.count, func(i int) bool { return p.value(i) >= target })
			if idx == p.count || p.value(idx) != target {
				continue
			}
			start := p.base + p.delta(idx)
			var (
				end     uint64
				hitLast bool
			)
			if idx+1 < p.count {
				end = p.base + p.delta(idx+1)
			} else if k == sc.totalPages-1 {
				end = sc.spanPostEnd
			} else {
				// No further targets can match this page because target == lastVal and targets are strictly increasing.
				// Break after appending because peekNextPageBase can shift sc.buf, invalidating lastVal's backing bytes.
				end, err = sc.peekNextPageBase()
				if err != nil {
					return err
				}
				hitLast = true
			}
			rng, err := entryRangeFromFramed(start, end, r.dir.postingsEnd)
			if err != nil {
				return err
			}
			*result = append(*result, PostingListOffset{LabelValue: target, Off: rng})
			if hitLast {
				break
			}
		}
	}
	return nil
}

func (r *pagedPostingsTable) scanSpanLabelValues(
	ctx context.Context,
	g, si int,
	preloaded []byte,
	prefix string,
	filter func(string) bool,
	filtered bool,
	result *[]PostingListOffset,
) (stopped bool, err error) {
	sc := newV4SpanScanner(ctx, r, g, si, preloaded, filtered)
	for sc.hasMore() {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		p, k, err := sc.nextPage()
		if err != nil {
			return false, err
		}
		firstEntry := 0
		if prefix != "" {
			if p.value(p.count-1) < prefix {
				continue
			}
			firstEntry = sort.Search(p.count, func(i int) bool { return p.value(i) >= prefix })
		}
		for i := firstEntry; i < p.count; i++ {
			value := p.value(i)
			if prefix != "" && !strings.HasPrefix(value, prefix) {
				return true, nil
			}
			if filter != nil && !filter(value) {
				continue
			}
			// Extract start and clone value (when filtered) before peekNextPageBase can shift sc.buf.
			start := p.base + p.delta(i)
			outVal := value
			if filtered {
				outVal = strings.Clone(value)
			}
			var end uint64
			if i+1 < p.count {
				end = p.base + p.delta(i+1)
			} else if k == sc.totalPages-1 {
				end = sc.spanPostEnd
			} else {
				end, err = sc.peekNextPageBase()
				if err != nil {
					return false, err
				}
			}
			rng, err := entryRangeFromFramed(start, end, r.dir.postingsEnd)
			if err != nil {
				return false, err
			}
			*result = append(*result, PostingListOffset{LabelValue: outVal, Off: rng})
		}
	}
	return false, nil
}

// v4SpanScanner streams pages [0 .. totalPages) of a single span in v4TargetBatchBytes (1 MiB)
// read windows for multi-page spans (or one read if a single page exceeds 1 MiB),
// with hardware CRC32C verification on every page and a 1-page lookahead slot for boundary entries.
type v4SpanScanner struct {
	ctx            context.Context
	r              *pagedPostingsTable
	g, si          int
	totalPages     int
	spanStartRel   uint64
	spanRelEnd     uint64
	spanPostStart  uint64
	spanPostEnd    uint64
	commonPrefix   string
	hasUpperFences bool
	hasMinBound    bool
	reuseScratch   bool

	buf             []byte
	bufPos          int
	bufLen          int
	curRel          uint64
	fileReadRel     uint64
	nextK           int
	prevLastPosting uint64
	prevKeyBuf      []byte

	peeked     bool
	peekedPage postingsPage
	peekedK    int
}

func newV4SpanScanner(ctx context.Context, r *pagedPostingsTable, g, si int, preloaded []byte, reuseScratch bool) *v4SpanScanner {
	startRel, size := r.dir.spanPageRange(g, si)
	postStart, postEnd := r.dir.spanPostingsRange(g, si)
	sc := &v4SpanScanner{
		ctx:            ctx,
		r:              r,
		g:              g,
		si:             si,
		totalPages:     int(r.dir.spanPageCount(g, si)),
		spanStartRel:   startRel,
		spanRelEnd:     startRel + size,
		spanPostStart:  postStart,
		spanPostEnd:    postEnd,
		commonPrefix:   r.dir.groupCommonPrefix(g),
		hasUpperFences: r.dir.groupHasUpperFences(g),
		hasMinBound:    r.dir.groupHasMinBound(g),
		reuseScratch:   reuseScratch,
		curRel:         startRel,
		fileReadRel:    startRel,
	}
	if preloaded != nil {
		sc.buf = preloaded
		sc.bufLen = len(preloaded)
		sc.fileReadRel = sc.spanRelEnd
	}
	return sc
}

func (s *v4SpanScanner) hasMore() bool {
	return s.peeked || s.nextK < s.totalPages
}

func (s *v4SpanScanner) ensureBytes(need uint64) error {
	if uint64(s.bufLen-s.bufPos) >= need {
		return nil
	}
	if need > uint64(math.MaxInt) {
		return encoding.ErrInvalidSize
	}
	remInBuf := s.bufLen - s.bufPos
	unreadInSpan := s.spanRelEnd - s.fileReadRel
	missing := need - uint64(remInBuf)
	if missing > unreadInSpan {
		return encoding.ErrInvalidSize
	}

	// Fetch a single oversized page (> v4TargetBatchBytes) in one read because
	// the entire page must sit contiguously in s.buf for CRC32C verification anyway.
	toRead := missing
	if missing <= v4TargetBatchBytes {
		toRead = min(unreadInSpan, v4TargetBatchBytes, uint64(math.MaxInt-remInBuf))
	}
	newLen := remInBuf + int(toRead)

	if s.reuseScratch {
		if cap(s.buf) < newLen {
			nextBuf := make([]byte, newLen)
			copy(nextBuf[:remInBuf], s.buf[s.bufPos:s.bufLen])
			s.buf = nextBuf
		} else {
			copy(s.buf[:remInBuf], s.buf[s.bufPos:s.bufLen])
			s.buf = s.buf[:newLen]
		}
	} else {
		// Unfiltered enumeration keeps yoloString references into completed chunks,
		// so never mutate s.buf in place when carrying a partial page into the next chunk.
		nextBuf := make([]byte, newLen)
		copy(nextBuf[:remInBuf], s.buf[s.bufPos:s.bufLen])
		s.buf = nextBuf
	}

	if err := s.r.source.readInto(s.ctx, s.buf[remInBuf:newLen], s.r.start+s.fileReadRel); err != nil {
		return err
	}
	s.bufPos = 0
	s.bufLen = newLen
	s.fileReadRel += toRead
	return nil
}

func (s *v4SpanScanner) peekNextPageBase() (uint64, error) {
	if s.peeked {
		return s.peekedPage.base, nil
	}
	p, k, err := s.nextPage()
	if err != nil {
		return 0, err
	}
	s.peeked = true
	s.peekedPage = p
	s.peekedK = k
	return p.base, nil
}

func (s *v4SpanScanner) nextPage() (postingsPage, int, error) {
	if s.peeked {
		s.peeked = false
		return s.peekedPage, s.peekedK, nil
	}
	if s.nextK >= s.totalPages {
		return postingsPage{}, 0, encoding.ErrInvalidSize
	}

	k := s.nextK
	remainingPages := uint64(s.totalPages - 1 - k)
	var pageBytes []byte

	if k == s.totalPages-1 {
		// Final page of a span (including 100% of uncapped K == 1 spans): exact size is known
		// from the span boundary, so verify CRC32C before trusting any page header bytes.
		exactSize := s.spanRelEnd - s.curRel
		if exactSize < postingsV4MinPageBytes {
			return postingsPage{}, 0, encoding.ErrInvalidSize
		}
		if err := s.ensureBytes(exactSize); err != nil {
			return postingsPage{}, 0, err
		}
		pageBytes = s.buf[s.bufPos : s.bufPos+int(exactSize)]
		if crc32.Checksum(pageBytes[:len(pageBytes)-4], castagnoliTable) != binary.BigEndian.Uint32(pageBytes[len(pageBytes)-4:]) {
			return postingsPage{}, 0, encoding.ErrInvalidChecksum
		}
	} else {
		// Intermediate page of a coalesced span (K > 1): validate header size bounds first so
		// corrupt nb cannot cause oversized allocations, then verify CRC32C.
		if err := s.ensureBytes(20); err != nil {
			return postingsPage{}, 0, err
		}
		hdr := s.buf[s.bufPos : s.bufPos+20]
		n := uint64(binary.BigEndian.Uint32(hdr[0:4]))
		nb := uint64(binary.BigEndian.Uint32(hdr[4:8]))
		width := uint64(hdr[16])
		if n == 0 || n > postingsV4MaxPageEntries || (width != 1 && width != 2 && width != 4 && width != 8) ||
			hdr[17] != 0 || hdr[18] != 0 || hdr[19] != 0 {
			return postingsPage{}, 0, errors.New("invalid postings page header")
		}
		pageSize := 20 + 4*(n+1) + width*n + nb + 4
		minRemBytes := postingsV4MinPageBytes * remainingPages
		if s.spanRelEnd-s.curRel < minRemBytes || pageSize > (s.spanRelEnd-s.curRel)-minRemBytes {
			return postingsPage{}, 0, encoding.ErrInvalidSize
		}
		if err := s.ensureBytes(pageSize); err != nil {
			return postingsPage{}, 0, err
		}
		pageBytes = s.buf[s.bufPos : s.bufPos+int(pageSize)]
		if crc32.Checksum(pageBytes[:len(pageBytes)-4], castagnoliTable) != binary.BigEndian.Uint32(pageBytes[len(pageBytes)-4:]) {
			return postingsPage{}, 0, encoding.ErrInvalidChecksum
		}
	}

	p, err := decodeValidatedV4PageBody(pageBytes, s.commonPrefix, s.spanPostStart, s.spanPostEnd, k == 0, remainingPages)
	if err != nil {
		return postingsPage{}, 0, err
	}

	// Cross-page and directory routing invariants.
	if k == 0 {
		if s.hasUpperFences {
			firstSuffix := p.value(0)[len(s.commonPrefix):]
			if s.si == 0 && s.hasMinBound && firstSuffix != s.r.dir.groupMinKeySuffix(s.g) {
				return postingsPage{}, 0, errors.New("postings page does not match routing")
			}
			if s.si > 0 && firstSuffix <= s.r.dir.spanFence(s.g, s.si-1) {
				return postingsPage{}, 0, errors.New("postings page does not match routing")
			}
		}
	} else {
		if p.base <= s.prevLastPosting || p.base-s.prevLastPosting < 8 {
			return postingsPage{}, 0, errors.New("postings offsets do not match page bounds")
		}
		if p.value(0) <= yoloString(s.prevKeyBuf) {
			return postingsPage{}, 0, errors.New("unsorted postings values")
		}
	}
	if s.hasUpperFences {
		lastSuffix := p.value(p.count - 1)[len(s.commonPrefix):]
		fence := s.r.dir.spanFence(s.g, s.si)
		if k < s.totalPages-1 {
			if lastSuffix >= fence {
				return postingsPage{}, 0, errors.New("postings page does not match routing")
			}
		} else if lastSuffix != fence {
			return postingsPage{}, 0, errors.New("postings page does not match routing")
		}
	}

	s.bufPos += len(pageBytes)
	s.curRel += uint64(len(pageBytes))
	s.nextK++
	s.prevLastPosting = p.base + p.delta(p.count-1)
	s.prevKeyBuf = append(s.prevKeyBuf[:0], p.value(p.count-1)...)
	return p, k, nil
}

// decodeValidatedV4PageBody decodes a CRC32C-verified V4 page and validates header, starts,
// value ordering, common prefix on both endpoints, and posting offset monotonicity/bounds.
func decodeValidatedV4PageBody(
	b []byte,
	commonPrefix string,
	spanPostStart, spanPostEnd uint64,
	isFirstPageInSpan bool,
	remainingPagesAfter uint64,
) (postingsPage, error) {
	n, nb := uint64(binary.BigEndian.Uint32(b)), uint64(binary.BigEndian.Uint32(b[4:]))
	width := uint64(b[16])
	if n == 0 || n > postingsV4MaxPageEntries || (width != 1 && width != 2 && width != 4 && width != 8) ||
		b[17] != 0 || b[18] != 0 || b[19] != 0 {
		return postingsPage{}, errors.New("invalid postings page header")
	}
	headerEnd := 20 + 4*(n+1) + width*n
	if headerEnd+nb+4 != uint64(len(b)) {
		return postingsPage{}, encoding.ErrInvalidSize
	}
	p := postingsPage{
		postingsPageDescriptor: postingsPageDescriptor{
			postingsStart: spanPostStart,
			postingsEnd:   spanPostEnd,
			size:          uint32(len(b)),
			count:         int(n),
		},
		base:   binary.BigEndian.Uint64(b[8:]),
		width:  int(width),
		starts: b[20 : 20+4*(n+1)],
		deltas: b[20+4*(n+1) : headerEnd],
		data:   b[headerEnd : headerEnd+nb],
	}
	if binary.BigEndian.Uint32(p.starts) != 0 {
		return postingsPage{}, errors.New("invalid postings value offsets")
	}

	minTrailingPostings := 8 * remainingPagesAfter
	if spanPostEnd < 8 || spanPostEnd-8 < minTrailingPostings {
		return postingsPage{}, errors.New("postings offset outside postings section")
	}
	maxAllowedPosting := spanPostEnd - 8 - minTrailingPostings

	var (
		prevStart uint32
		prevValue string
		prevDelta uint64
	)
	for i := range p.count {
		next := binary.BigEndian.Uint32(p.starts[4*(i+1):])
		if uint64(next) > nb || next < prevStart || (i == p.count-1 && uint64(next) != nb) {
			return postingsPage{}, errors.New("invalid postings value offsets")
		}
		value := yoloString(p.data[prevStart:next])
		if i > 0 && value <= prevValue {
			return postingsPage{}, errors.New("unsorted postings values")
		}
		// Sorted values share commonPrefix iff both endpoints have it.
		if (i == 0 || i == p.count-1) && !strings.HasPrefix(value, commonPrefix) {
			return postingsPage{}, errors.New("unsorted postings values")
		}
		delta := p.delta(i)
		if i == 0 {
			if delta != 0 || (isFirstPageInSpan && p.base != spanPostStart) {
				return postingsPage{}, errors.New("postings offsets do not match page bounds")
			}
		} else if delta <= prevDelta || delta-prevDelta < 8 {
			return postingsPage{}, errors.New("postings offsets do not match page bounds")
		}
		if delta > math.MaxUint64-p.base || p.base+delta < spanPostStart || p.base+delta > maxAllowedPosting {
			return postingsPage{}, errors.New("postings offset outside postings section")
		}
		prevStart = next
		prevValue = value
		prevDelta = delta
	}
	return p, nil
}

// buildDirectoryFromPPOT0002 constructs an in-memory SparsePostingsDirectoryV4 directly from raw PPOT0002
// without requiring a SymbolsTable (used by NewPostingsOffsetsTableV4 standalone callers/tests).
func buildDirectoryFromPPOT0002(ctx context.Context, source *pagedSource, start, end, postingsStart uint64) (*SparsePostingsDirectoryV4, error) {
	h, err := source.read(ctx, start, postingsV4HeaderLen)
	if err != nil {
		return nil, err
	}
	off, size, err := ReadPPOT0002Header(h, start, end)
	if err != nil {
		return nil, err
	}
	root, err := source.read(ctx, off, size)
	if err != nil {
		return nil, err
	}
	if crc32.Checksum(root[:len(root)-4], castagnoliTable) != binary.BigEndian.Uint32(root[len(root)-4:]) {
		return nil, encoding.ErrInvalidChecksum
	}
	d := encoding.Decbuf{B: root[:len(root)-4]}
	n := d.Be32()
	if uint64(n) > uint64(d.Len())/31 {
		return nil, encoding.ErrInvalidSize
	}

	dir := &SparsePostingsDirectoryV4{
		groups:            make([]labelGroupV4, 0, int(n)),
		postingsStart:     postingsStart,
		postingsEnd:       start,
		pagesEndRelOffset: off - start,
		effectiveSampling: 1,
	}
	var (
		labelNameArena  strings.Builder
		nameSlices      []nameSymEntry
		prevName        string
		nextPage        = start + postingsV4HeaderLen
		totalEntriesAll uint64
		prevPosting     uint64
		prevCount       uint32
		prevGroupEndIdx = -1
	)

	appendBlob := func(s string) {
		dir.stringBlob = append(dir.stringBlob, s...)
		endOff := uint64(len(dir.stringBlob))
		if len(dir.wideBlobEnds) > 0 {
			dir.wideBlobEnds = append(dir.wideBlobEnds, endOff)
			return
		}
		if endOff > math.MaxUint32 {
			dir.wideBlobEnds = make([]uint64, len(dir.blobEnds), len(dir.blobEnds)+1)
			for idx, v := range dir.blobEnds {
				dir.wideBlobEnds[idx] = uint64(v)
			}
			dir.blobEnds = nil
			dir.wideBlobEnds = append(dir.wideBlobEnds, endOff)
			return
		}
		dir.blobEnds = append(dir.blobEnds, uint32(endOff))
	}

	appendSpan := func(pageRelEnd, postRelEnd uint64, fence string) {
		if len(dir.widePageRelEnds) > 0 {
			dir.widePageRelEnds = append(dir.widePageRelEnds, pageRelEnd)
		} else if pageRelEnd > math.MaxUint32 {
			dir.widePageRelEnds = make([]uint64, len(dir.spanPageRelEnds), len(dir.spanPageRelEnds)+1)
			for idx, v := range dir.spanPageRelEnds {
				dir.widePageRelEnds[idx] = uint64(v)
			}
			dir.spanPageRelEnds = nil
			dir.widePageRelEnds = append(dir.widePageRelEnds, pageRelEnd)
		} else {
			dir.spanPageRelEnds = append(dir.spanPageRelEnds, uint32(pageRelEnd))
		}

		if len(dir.widePostingsRelEnds) > 0 {
			dir.widePostingsRelEnds = append(dir.widePostingsRelEnds, postRelEnd)
		} else if postRelEnd > math.MaxUint32 {
			dir.widePostingsRelEnds = make([]uint64, len(dir.spanPostingsRelEnds), len(dir.spanPostingsRelEnds)+1)
			for idx, v := range dir.spanPostingsRelEnds {
				dir.widePostingsRelEnds[idx] = uint64(v)
			}
			dir.spanPostingsRelEnds = nil
			dir.widePostingsRelEnds = append(dir.widePostingsRelEnds, postRelEnd)
		} else {
			dir.spanPostingsRelEnds = append(dir.spanPostingsRelEnds, uint32(postRelEnd))
		}
		appendBlob(fence)
	}

	setPostingsRelEnd := func(slot int, val uint64) {
		if len(dir.widePostingsRelEnds) > 0 {
			dir.widePostingsRelEnds[slot] = val
			return
		}
		if val > math.MaxUint32 {
			dir.widePostingsRelEnds = make([]uint64, len(dir.spanPostingsRelEnds))
			for idx, v := range dir.spanPostingsRelEnds {
				dir.widePostingsRelEnds[idx] = uint64(v)
			}
			dir.spanPostingsRelEnds = nil
			dir.widePostingsRelEnds[slot] = val
			return
		}
		dir.spanPostingsRelEnds[slot] = uint32(val)
	}

	for i := range n {
		name, prefix := d.UvarintStr(), d.UvarintStr()
		np := d.Be32()
		if d.Err() != nil || len(prefix) > postingsV4MaxPPOTPrefix || np == 0 || uint64(np) > uint64(d.Len())/25 || (i > 0 && name <= prevName) {
			return nil, errors.New("invalid postings group")
		}
		prevName = name
		if name != "" {
			st := labelNameArena.Len()
			labelNameArena.WriteString(name)
			nameSlices = append(nameSlices, nameSymEntry{start: st, end: labelNameArena.Len()})
		}

		appendBlob(name)
		appendBlob(prefix)
		appendBlob("") // MinKeySuffix absent

		spanStart := uint32(len(dir.spanPageRelEnds))
		if len(dir.widePageRelEnds) > 0 {
			spanStart = uint32(len(dir.widePageRelEnds))
		}
		var (
			grpFirstPageRel  uint64
			grpFirstPostings uint64
			grpPageRelEnd    uint64
			grpEntries       uint64
			lastEnd          string
		)
		for j := range np {
			po, ps, count := d.Be64(), d.Be32(), d.Be32()
			firstPosting := d.Be64()
			fence := d.UvarintStr()
			if d.Err() != nil || po != nextPage || po > off || uint64(ps) > off-po ||
				ps < postingsV4MinPageBytes || count == 0 || count > postingsV4MaxPageEntries ||
				(j > 0 && fence <= lastEnd) {
				return nil, errors.New("invalid postings page descriptor")
			}
			if grpEntries+uint64(count) > uint64(math.MaxInt) {
				return nil, encoding.ErrInvalidSize
			}
			grpEntries += uint64(count)
			dir.effectiveSampling = max(dir.effectiveSampling, int(count))
			totalEntriesAll += uint64(count)
			if totalEntriesAll > math.MaxUint32 {
				return nil, errors.New("too many postings entries")
			}
			if firstPosting < postingsStart || firstPosting > start || uint64(count)*8 > start-firstPosting {
				return nil, errors.New("invalid postings page bounds")
			}
			if prevCount != 0 && (firstPosting <= prevPosting || firstPosting-prevPosting < uint64(prevCount)*8) {
				return nil, errors.New("invalid postings page bounds")
			}
			if j == 0 {
				grpFirstPageRel = po - start
				grpFirstPostings = firstPosting
				if prevGroupEndIdx >= 0 {
					prevG := &dir.groups[prevGroupEndIdx]
					prevG.postingsEnd = firstPosting
					setPostingsRelEnd(int(prevG.spanStart)+int(prevG.spanCount)-1, firstPosting-prevG.firstPostingsOffset)
				}
			} else {
				// Patch previous span's postingsRelEnd now that we know this span's firstPosting.
				setPostingsRelEnd(int(spanStart)+int(j)-1, firstPosting-grpFirstPostings)
			}
			grpPageRelEnd += uint64(ps)
			appendSpan(grpPageRelEnd, start-grpFirstPostings, fence)
			prevPosting, prevCount = firstPosting, count
			nextPage = po + uint64(ps)
			lastEnd = fence
		}
		if np == 1 && (prefix != "" || lastEnd != "") {
			return nil, errors.New("invalid single-page routing")
		}
		var flags uint8
		if np > 1 {
			flags |= dirGroupFlagHasUpperFences
		}
		dir.groups = append(dir.groups, labelGroupV4{
			firstPageRelOffset:  grpFirstPageRel,
			endPageRelOffset:    grpFirstPageRel + grpPageRelEnd,
			firstPostingsOffset: grpFirstPostings,
			postingsEnd:         start,
			spanStart:           spanStart,
			spanCount:           np,
			totalEntries:        uint32(grpEntries),
			totalPages:          np,
			flags:               flags,
		})
		prevGroupEndIdx = len(dir.groups) - 1
	}
	if d.Err() != nil || d.Len() != 0 || nextPage != off {
		return nil, errors.New("invalid postings directory")
	}

	if len(dir.groups) > 0 {
		hashCap := 1
		for hashCap < len(dir.groups)*2 {
			hashCap <<= 1
		}
		dir.groupHash = make([]uint32, hashCap)
		mask := uint64(hashCap - 1)
		for g := range dir.groups {
			idx := hashLabelName(dir.groupName(g)) & mask
			for dir.groupHash[idx] != 0 {
				idx = (idx + 1) & mask
			}
			dir.groupHash[idx] = uint32(g + 1)
		}
	}

	arena := labelNameArena.String()
	dir.labelNames = make([]string, len(nameSlices))
	for i, s := range nameSlices {
		dir.labelNames[i] = arena[s.start:s.end]
	}

	return dir, nil
}

type postingsPageDescriptor struct {
	postingsStart, postingsEnd uint64
	size                       uint32
	count                      int
	end                        string
}

type postingsPage struct {
	postingsPageDescriptor
	starts, deltas, data []byte
	base                 uint64
	width                int
}

func (p *postingsPage) value(i int) string {
	a, b := binary.BigEndian.Uint32(p.starts[4*i:]), binary.BigEndian.Uint32(p.starts[4*(i+1):])
	return yoloString(p.data[a:b])
}

func (p *postingsPage) delta(i int) uint64 {
	b := p.deltas[i*p.width:]
	switch p.width {
	case 1:
		return uint64(b[0])
	case 2:
		return uint64(binary.BigEndian.Uint16(b))
	case 4:
		return uint64(binary.BigEndian.Uint32(b))
	default:
		return binary.BigEndian.Uint64(b)
	}
}
