// SPDX-License-Identifier: AGPL-3.0-only

package index

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/maphash"
	"io"
	"math"
	"slices"
	"sort"
	"strings"

	"github.com/grafana/dskit/runutil"
	"github.com/prometheus/prometheus/tsdb/encoding"
	"github.com/prometheus/prometheus/tsdb/index"

	streamencoding "github.com/grafana/mimir/pkg/storage/indexheader/encoding"
)

const (
	postingsV4HeaderLen         = 28
	postingsV4Magic             = "PPOT0002"
	postingsV4MinPageBytes      = 33
	postingsV4MaxPageEntries    = 128
	postingsV4MaxPPOTPrefix     = 64 << 10
	postingsV4MiniBlockSize     = 4096
	postingsV4MinSampleFactor   = 32
	postingsV4MaxPreallocGroups = 16384
	postingsV4MaxPreallocSpans  = 65536
	postingsV4MaxPreallocBlob   = 1 << 20

	// PostingsV4Paged GroupFlags bits.
	postingsV4FlagHasNameSymbolID uint8 = 1 << 0
	postingsV4FlagHasUpperFences  uint8 = 1 << 1
	postingsV4FlagHasMinBound     uint8 = 1 << 2
	postingsV4FlagPageWidthShift        = 3
	postingsV4FlagPostWidthShift        = 5
	postingsV4FlagExplicitCounts  uint8 = 1 << 7

	// Internal labelGroupV4.flags bits.
	dirGroupFlagHasUpperFences uint8 = 1 << 0
	dirGroupFlagHasMinBound    uint8 = 1 << 1
)

// labelGroupV4 is an exact 56-byte pointer-free descriptor for one label group.
type labelGroupV4 struct {
	firstPageRelOffset  uint64
	endPageRelOffset    uint64
	firstPostingsOffset uint64
	postingsEnd         uint64
	spanStart           uint32
	spanCount           uint32
	totalEntries        uint32
	totalPages          uint32
	flags               uint8
	_                   [7]byte
}

// V4LabelStat summarizes one non-empty label group from SparsePostingsDirectoryV4 without reading value pages.
type V4LabelStat struct {
	Name          string
	TotalEntries  uint32
	TotalPages    uint32
	PageBytes     uint64
	PostingsBytes uint64
}

// SparsePostingsDirectoryV4 is a pointer-free block-wide columnar postings directory for TSDB index v4.
type SparsePostingsDirectoryV4 struct {
	groups []labelGroupV4
	// groupHash maps hash(name) -> uint32(groupIdx+1) using open addressing over a power-of-2 table
	// keyed by a per-directory randomized maphash seed to prevent collision-based CPU exhaustion.
	groupHash     []uint32
	groupHashSeed maphash.Seed

	// stringBlob stores Name, CommonPrefix, MinKeySuffix, and retained SpanMaxKeySuffixes consecutively.
	// Group g starts at slot base = 3*g + int(groups[g].spanStart):
	//   base+0: Name, base+1: CommonPrefix, base+2: MinKeySuffix, base+3+i: SpanMaxKeySuffix[i].
	stringBlob   []byte
	blobEnds     []uint32
	wideBlobEnds []uint64

	// Group-relative cumulative end offsets indexed at block-wide slot = int(groups[g].spanStart) + i.
	// Intra-group span i == 0 starts at relative offset 0; span i > 0 starts at relEndAt(slot-1).
	spanPageRelEnds     []uint32
	widePageRelEnds     []uint64
	spanPostingsRelEnds []uint32
	widePostingsRelEnds []uint64

	// spanPageCounts is nil when every retained span in the block has PageCount == 1.
	spanPageCounts []uint32

	// labelNames is backed by its own small cloned string arena so LabelNames() never pins stringBlob.
	labelNames []string

	postingsStart     uint64
	postingsEnd       uint64
	pagesEndRelOffset uint64
	effectiveSampling int
}

// GroupCount returns the number of label groups (including "" if present).
func (d *SparsePostingsDirectoryV4) GroupCount() int {
	return len(d.groups)
}

// LabelNames returns sorted non-empty label names backed by a dedicated small arena.
func (d *SparsePostingsDirectoryV4) LabelNames() []string {
	out := make([]string, len(d.labelNames))
	copy(out, d.labelNames)
	return out
}

// EffectiveSampling returns the effective postings sampling factor after load-time coalescing.
func (d *SparsePostingsDirectoryV4) EffectiveSampling() int {
	return max(1, d.effectiveSampling)
}

// PagesEndRelOffset returns the end of the final value page relative to PostingsTable start.
func (d *SparsePostingsDirectoryV4) PagesEndRelOffset() uint64 {
	return d.pagesEndRelOffset
}

// LabelStats returns per-label metadata for all non-empty label groups without reading value pages.
func (d *SparsePostingsDirectoryV4) LabelStats() []V4LabelStat {
	stats := make([]V4LabelStat, 0, len(d.labelNames))
	for g := range d.groups {
		name := d.groupName(g)
		if name == "" {
			continue
		}
		grp := &d.groups[g]
		stats = append(stats, V4LabelStat{
			Name:          strings.Clone(name),
			TotalEntries:  grp.totalEntries,
			TotalPages:    grp.totalPages,
			PageBytes:     grp.endPageRelOffset - grp.firstPageRelOffset,
			PostingsBytes: grp.postingsEnd - grp.firstPostingsOffset,
		})
	}
	return stats
}

func (d *SparsePostingsDirectoryV4) blobEndAt(slot int) uint64 {
	if len(d.wideBlobEnds) > 0 {
		return d.wideBlobEnds[slot]
	}
	return uint64(d.blobEnds[slot])
}

func (d *SparsePostingsDirectoryV4) blobSlice(slot int) string {
	var start uint64
	if slot > 0 {
		start = d.blobEndAt(slot - 1)
	}
	end := d.blobEndAt(slot)
	return yoloString(d.stringBlob[start:end])
}

func (d *SparsePostingsDirectoryV4) groupBaseSlot(g int) int {
	return 3*g + int(d.groups[g].spanStart)
}

func (d *SparsePostingsDirectoryV4) groupName(g int) string {
	return d.blobSlice(d.groupBaseSlot(g))
}

func (d *SparsePostingsDirectoryV4) groupCommonPrefix(g int) string {
	return d.blobSlice(d.groupBaseSlot(g) + 1)
}

func (d *SparsePostingsDirectoryV4) groupMinKeySuffix(g int) string {
	return d.blobSlice(d.groupBaseSlot(g) + 2)
}

func (d *SparsePostingsDirectoryV4) groupHasUpperFences(g int) bool {
	return d.groups[g].flags&dirGroupFlagHasUpperFences != 0
}

func (d *SparsePostingsDirectoryV4) groupHasMinBound(g int) bool {
	return d.groups[g].flags&dirGroupFlagHasMinBound != 0
}

func (d *SparsePostingsDirectoryV4) spanFence(g int, i int) string {
	return d.blobSlice(d.groupBaseSlot(g) + 3 + i)
}

func (d *SparsePostingsDirectoryV4) pageRelEndAt(slot int) uint64 {
	if len(d.widePageRelEnds) > 0 {
		return d.widePageRelEnds[slot]
	}
	return uint64(d.spanPageRelEnds[slot])
}

func (d *SparsePostingsDirectoryV4) postingsRelEndAt(slot int) uint64 {
	if len(d.widePostingsRelEnds) > 0 {
		return d.widePostingsRelEnds[slot]
	}
	return uint64(d.spanPostingsRelEnds[slot])
}

func (d *SparsePostingsDirectoryV4) spanPageRange(g int, i int) (startRel uint64, size uint64) {
	grp := &d.groups[g]
	slot := int(grp.spanStart) + i
	var relStart uint64
	if i > 0 {
		relStart = d.pageRelEndAt(slot - 1)
	}
	relEnd := d.pageRelEndAt(slot)
	return grp.firstPageRelOffset + relStart, relEnd - relStart
}

func (d *SparsePostingsDirectoryV4) spanPostingsRange(g int, i int) (start uint64, end uint64) {
	grp := &d.groups[g]
	slot := int(grp.spanStart) + i
	var relStart uint64
	if i > 0 {
		relStart = d.postingsRelEndAt(slot - 1)
	}
	relEnd := d.postingsRelEndAt(slot)
	return grp.firstPostingsOffset + relStart, grp.firstPostingsOffset + relEnd
}

func (d *SparsePostingsDirectoryV4) spanPageCount(g int, i int) uint32 {
	if len(d.spanPageCounts) == 0 {
		return 1
	}
	return d.spanPageCounts[int(d.groups[g].spanStart)+i]
}

func (d *SparsePostingsDirectoryV4) buildGroupHash() {
	if len(d.groups) == 0 {
		d.groupHash = nil
		return
	}
	d.groupHashSeed = maphash.MakeSeed()
	hashCap := 1
	for hashCap < len(d.groups)*2 {
		hashCap <<= 1
	}
	d.groupHash = make([]uint32, hashCap)
	mask := uint64(hashCap - 1)
	for g := range d.groups {
		idx := maphash.String(d.groupHashSeed, d.groupName(g)) & mask
		for d.groupHash[idx] != 0 {
			idx = (idx + 1) & mask
		}
		d.groupHash[idx] = uint32(g + 1)
	}
}

func (d *SparsePostingsDirectoryV4) lookupGroup(name string) int {
	if len(d.groupHash) == 0 {
		return -1
	}
	mask := uint64(len(d.groupHash) - 1)
	idx := maphash.String(d.groupHashSeed, name) & mask
	for {
		entry := d.groupHash[idx]
		if entry == 0 {
			return -1
		}
		g := int(entry - 1)
		if d.groupName(g) == name {
			return g
		}
		idx = (idx + 1) & mask
	}
}

// valueSpan returns the candidate span index for an exact value lookup on group g (with SpanCount >= 1),
// or int(groups[g].spanCount) when pruned out of range.
func (d *SparsePostingsDirectoryV4) valueSpan(g int, value string) int {
	m := int(d.groups[g].spanCount)
	if m == 0 {
		return 0
	}
	if !d.groupHasUpperFences(g) {
		return 0
	}
	prefix := d.groupCommonPrefix(g)
	if !strings.HasPrefix(value, prefix) {
		return m
	}
	suffix := value[len(prefix):]
	if d.groupHasMinBound(g) && suffix < d.groupMinKeySuffix(g) {
		return m
	}
	return sort.Search(m, func(j int) bool { return d.spanFence(g, j) >= suffix })
}

// prefixSpans returns the conservative half-open span interval [first, last) matching prefix
// on group g (with SpanCount >= 1).
func (d *SparsePostingsDirectoryV4) prefixSpans(g int, prefix string) (int, int) {
	m := int(d.groups[g].spanCount)
	if m == 0 {
		return 0, 0
	}
	if !d.groupHasUpperFences(g) {
		return 0, m
	}
	commonPrefix := d.groupCommonPrefix(g)
	if len(prefix) <= len(commonPrefix) {
		if strings.HasPrefix(commonPrefix, prefix) {
			return 0, m
		}
		return 0, 0
	}
	if !strings.HasPrefix(prefix, commonPrefix) {
		return 0, 0
	}
	suffix := prefix[len(commonPrefix):]
	// Only prune on MinKeySuffix when every string starting with suffix sorts strictly below MinKeySuffix.
	if d.groupHasMinBound(g) {
		minSuffix := d.groupMinKeySuffix(g)
		if minSuffix > suffix && !strings.HasPrefix(minSuffix, suffix) {
			return 0, 0
		}
	}
	first := sort.Search(m, func(j int) bool { return d.spanFence(g, j) >= suffix })
	if first == m {
		return 0, 0
	}
	last := sort.Search(m, func(j int) bool {
		f := d.spanFence(g, j)
		return f > suffix && !strings.HasPrefix(f, suffix)
	})
	return first, min(last+1, m)
}

// ReadPPOT0002Header validates the 28-byte PPOT0002 table header and returns the directory offset and size.
func ReadPPOT0002Header(h []byte, tableOrigin, tableEnd uint64) (dirOffset, dirSize uint64, err error) {
	if len(h) != postingsV4HeaderLen {
		return 0, 0, encoding.ErrInvalidSize
	}
	if string(h[:8]) != postingsV4Magic || crc32.Checksum(h[:24], castagnoliTable) != binary.BigEndian.Uint32(h[24:]) {
		return 0, 0, errors.New("invalid paged postings header")
	}
	off, size := binary.BigEndian.Uint64(h[8:]), binary.BigEndian.Uint64(h[16:])
	if off < tableOrigin+postingsV4HeaderLen || off > tableEnd || size < 8 || size > tableEnd-off {
		return 0, 0, encoding.ErrInvalidSize
	}
	return off, size, nil
}

// PostingsV4EncodeOptions configures encoding a PPOT0002 directory into SparseFormatV2 Section 2.
type PostingsV4EncodeOptions struct {
	DirReader           io.ReaderAt
	DirSize             uint64
	PostingsStart       uint64
	PostingsTableOrigin uint64
	DirOffsetInTSDB     uint64
	TargetSampleFactor  int
	PageReader          func(ctx context.Context, relOffset, size uint64) ([]byte, error)
	StrictPage0         bool
	SymbolsTable        *SymbolsTable
}

// PostingsV4EncodeSummary holds the aggregate Section 2 metadata written into the SparseFormatV2 fixed header.
type PostingsV4EncodeSummary struct {
	GroupCount               uint32
	TotalSpans               uint32
	TotalUnpackedStringBytes uint64
	PagesEndRelOffset        uint64
	PostingsSamplingFactor   uint32
	PostingsDirCRC32C        uint32
}

// EncodePostingsV4PagedFromPPOT validates a PPOT0002 directory via io.ReaderAt and streams Section 2
// (PostingsV4Paged) to w using bounded scratch memory (< 1 MiB even for multi-million-value labels).
func EncodePostingsV4PagedFromPPOT(ctx context.Context, w io.Writer, opts PostingsV4EncodeOptions) (summary PostingsV4EncodeSummary, err error) {
	if err := ctx.Err(); err != nil {
		return PostingsV4EncodeSummary{}, err
	}
	if opts.DirSize < 8 || opts.DirOffsetInTSDB < opts.PostingsTableOrigin+postingsV4HeaderLen || opts.PostingsStart > opts.PostingsTableOrigin {
		return PostingsV4EncodeSummary{}, encoding.ErrInvalidSize
	}
	targetFactor := max(opts.TargetSampleFactor, postingsV4MinSampleFactor)
	if uint64(targetFactor) > math.MaxInt32 {
		targetFactor = math.MaxInt32
	}

	// Verify the PPOT0002 root directory CRC32C upfront so directory-checksum corruption always reports
	// tsdb/encoding.ErrInvalidChecksum regardless of where a flipped byte appears.
	dirCRC, err := verifyReaderAtCRC32C(ctx, opts.DirReader, opts.DirSize)
	if err != nil {
		return PostingsV4EncodeSummary{}, err
	}

	dirBodyEnd := opts.DirSize - 4
	sc := newReaderAtScanner(opts.DirReader, dirBodyEnd)
	groupCount, err := sc.readBE32()
	if err != nil {
		return PostingsV4EncodeSummary{}, err
	}
	if uint64(groupCount) > sc.remaining()/31 {
		return PostingsV4EncodeSummary{}, encoding.ErrInvalidSize
	}

	summary.PostingsSamplingFactor = uint32(targetFactor)
	summary.PagesEndRelOffset = postingsV4HeaderLen
	summary.PostingsDirCRC32C = dirCRC
	if groupCount == 0 {
		if sc.remaining() != 0 || opts.DirOffsetInTSDB != opts.PostingsTableOrigin+postingsV4HeaderLen {
			return PostingsV4EncodeSummary{}, errors.New("invalid postings directory")
		}
		return summary, nil
	}

	var (
		symDecbuf     streamencoding.Decbuf
		symDecbufOpen bool
		symLastEnd    int
		curSampleIdx  int
	)
	defer func() {
		if symDecbufOpen {
			runutil.CloseWithErrCapture(&err, &symDecbuf, "close symbols lookup buffer")
		}
	}()

	bw := bufio.NewWriterSize(w, 32*1024)
	var (
		nextPageAbs     = opts.PostingsTableOrigin + postingsV4HeaderLen
		totalEntriesAll uint64
		prevPosting     uint64
		prevCount       uint32
		prevName        string
		prevSymID       uint32
		hasPrevSymID    bool
		lastEndBuf      []byte
		curFenceBuf     []byte
		nameBuf         []byte
		prefixBuf       []byte
		miniCounts      [postingsV4MiniBlockSize]uint32
		miniPageBytes   [postingsV4MiniBlockSize]uint64
		miniPostBytes   [postingsV4MiniBlockSize]uint64
		prevRefBuf      []byte
	)

	for i := range groupCount {
		if err := ctx.Err(); err != nil {
			return PostingsV4EncodeSummary{}, err
		}
		nameBuf, err = sc.readUvarintBytes(nameBuf[:0])
		if err != nil {
			return PostingsV4EncodeSummary{}, errors.New("invalid postings group")
		}
		name := string(nameBuf)
		prefixBuf, err = sc.readUvarintBytes(prefixBuf[:0])
		if err != nil {
			return PostingsV4EncodeSummary{}, errors.New("invalid postings group")
		}
		ppotPrefix := string(prefixBuf)
		np, err := sc.readBE32()
		if err != nil || len(ppotPrefix) > postingsV4MaxPPOTPrefix || np == 0 || uint64(np) > sc.remaining()/25 || (i > 0 && name <= prevName) {
			return PostingsV4EncodeSummary{}, errors.New("invalid postings group")
		}
		prevName = name
		spansStartPos := sc.pos

		// Pass 1 over group i's page descriptors: validate PPOT0002 invariants and compute group totals/widths.
		var (
			firstPageRel     uint64
			firstPageSize    uint64
			firstPageCount   uint32
			firstPageFence   string
			firstPostingsOff uint64
			groupPageBytes   uint64
			groupEntries     uint64
			maxPageBytes     uint64
			maxPostBytes     uint64
		)
		lastEndBuf = lastEndBuf[:0]
		for j := range np {
			po, err1 := sc.readBE64()
			ps, err2 := sc.readBE32()
			count, err3 := sc.readBE32()
			firstPosting, err4 := sc.readBE64()
			var err5 error
			curFenceBuf, err5 = sc.readUvarintBytes(curFenceBuf[:0])
			if err1 != nil || err2 != nil || err3 != nil || err4 != nil || err5 != nil ||
				po != nextPageAbs || po > opts.DirOffsetInTSDB || uint64(ps) > opts.DirOffsetInTSDB-po ||
				ps < postingsV4MinPageBytes || count == 0 || count > postingsV4MaxPageEntries ||
				(j > 0 && bytes.Compare(curFenceBuf, lastEndBuf) <= 0) {
				return PostingsV4EncodeSummary{}, errors.New("invalid postings page descriptor")
			}
			if groupEntries+uint64(count) > uint64(math.MaxInt) {
				return PostingsV4EncodeSummary{}, encoding.ErrInvalidSize
			}
			groupEntries += uint64(count)
			totalEntriesAll += uint64(count)
			if totalEntriesAll > math.MaxUint32 {
				return PostingsV4EncodeSummary{}, errors.New("too many postings entries")
			}
			if firstPosting < opts.PostingsStart || firstPosting > opts.PostingsTableOrigin || uint64(count)*8 > opts.PostingsTableOrigin-firstPosting {
				return PostingsV4EncodeSummary{}, errors.New("invalid postings page bounds")
			}
			if prevCount != 0 && (firstPosting <= prevPosting || firstPosting-prevPosting < uint64(prevCount)*8) {
				return PostingsV4EncodeSummary{}, errors.New("invalid postings page bounds")
			}
			if j == 0 {
				firstPageRel = po - opts.PostingsTableOrigin
				firstPageSize = uint64(ps)
				firstPageCount = count
				firstPostingsOff = firstPosting
				if np > 1 {
					firstPageFence = string(curFenceBuf)
				}
			} else {
				spanPostLen := firstPosting - prevPosting
				maxPostBytes = max(maxPostBytes, spanPostLen)
			}
			maxPageBytes = max(maxPageBytes, uint64(ps))
			groupPageBytes += uint64(ps)
			prevPosting, prevCount = firstPosting, count
			nextPageAbs = po + uint64(ps)
			lastEndBuf = append(lastEndBuf[:0], curFenceBuf...)
		}
		if np == 1 && (ppotPrefix != "" || len(lastEndBuf) != 0) {
			return PostingsV4EncodeSummary{}, errors.New("invalid single-page routing")
		}
		nextGroupDirPos := sc.pos

		// Determine groupPostingsEnd by peeking group i+1's first descriptor (or PostingsTableOrigin on last group).
		var groupPostingsEnd uint64
		if i == groupCount-1 {
			if sc.remaining() != 0 || nextPageAbs != opts.DirOffsetInTSDB {
				return PostingsV4EncodeSummary{}, errors.New("invalid postings directory")
			}
			groupPostingsEnd = opts.PostingsTableOrigin
		} else {
			peekNextPosting, err := peekNextGroupFirstPosting(sc)
			if err != nil {
				return PostingsV4EncodeSummary{}, err
			}
			if peekNextPosting < opts.PostingsStart || peekNextPosting > opts.PostingsTableOrigin ||
				peekNextPosting <= prevPosting || peekNextPosting-prevPosting < uint64(prevCount)*8 {
				return PostingsV4EncodeSummary{}, errors.New("invalid postings page bounds")
			}
			groupPostingsEnd = peekNextPosting
		}
		lastPagePostBytes := groupPostingsEnd - prevPosting
		maxPostBytes = max(maxPostBytes, lastPagePostBytes)
		groupPostingsBytes := groupPostingsEnd - firstPostingsOff

		// Inspect Page 0 locally when available to populate single-value RAM bounds, 1-page LCP/fences, and MinKeySuffix.
		var (
			commonPrefix           = ppotPrefix
			hasUpperFences         = np > 1
			hasMinBound            = false
			minKeySuffix           string
			singlePageMaxKeySuffix string
			spanCount              = np
			explicitPageCounts     = false
		)
		if opts.PageReader != nil {
			page0Bytes, readErr := opts.PageReader(ctx, firstPageRel, firstPageSize)
			if readErr != nil {
				if opts.StrictPage0 {
					return PostingsV4EncodeSummary{}, readErr
				}
			} else {
				firstPagePostEnd := groupPostingsEnd
				if np > 1 {
					// Read descriptor 1's firstPosting to get exact postingsEnd of Page 0 for full validation.
					sc.resetAt(spansStartPos)
					secondPosting, err := readSecondDescriptorFirstPosting(sc)
					if err != nil {
						return PostingsV4EncodeSummary{}, err
					}
					firstPagePostEnd = secondPosting
				}
				page0, decErr := decodeRawV4Page(page0Bytes, int(firstPageCount), firstPostingsOff, firstPagePostEnd, ppotPrefix, firstPageFence, np > 1)
				if decErr != nil {
					if opts.StrictPage0 {
						return PostingsV4EncodeSummary{}, decErr
					}
					// Local BinaryFormatV1 fallback: degrade only this group so open succeeds and
					// query-time reads return tsdb/encoding.ErrInvalidChecksum.
				} else if np == 1 {
					if groupEntries == 1 {
						// Single-value exact group stored in RAM with SpanCount == 0.
						commonPrefix = string(page0.value(0))
						hasUpperFences = true
						hasMinBound = false
						spanCount = 0
					} else {
						minVal := page0.value(0)
						maxVal := page0.value(page0.count - 1)
						lcp := longestCommonPrefix(minVal, maxVal)
						commonPrefix = string(minVal[:lcp])
						hasUpperFences = true
						hasMinBound = true
						minKeySuffix = string(minVal[lcp:])
						singlePageMaxKeySuffix = string(maxVal[lcp:])
						spanCount = 1
					}
				} else {
					hasMinBound = true
					minKeySuffix = string(page0.value(0)[len(commonPrefix):])
				}
			}
		}

		// Apply build-time span coalescing if TargetSampleFactor > 32 on multi-page groups.
		if np > 1 && targetFactor > postingsV4MinSampleFactor {
			coalesced := clampUint64((groupEntries+uint64(targetFactor)-1)/uint64(targetFactor), 1, uint64(np))
			if coalesced < uint64(np) {
				spanCount = uint32(coalesced)
				explicitPageCounts = true
				sc.resetAt(spansStartPos)
				maxPageBytes, maxPostBytes, err = computeCoalescedWidths(sc, np, spanCount, groupPostingsEnd)
				if err != nil {
					return PostingsV4EncodeSummary{}, err
				}
			}
		}

		// Resolve NameSymbolID lazily only when encountering a non-empty label name.
		var (
			hasNameSymID bool
			nameSymID    uint32
		)
		if name != "" {
			if opts.SymbolsTable == nil || opts.SymbolsTable.sparseSymbols.NumOffsets() == 0 {
				return PostingsV4EncodeSummary{}, errors.New("no symbols")
			}
			if !symDecbufOpen {
				symDecbuf = opts.SymbolsTable.newDecbuf()
				if err := symDecbuf.Err(); err != nil {
					_ = symDecbuf.Close()
					return PostingsV4EncodeSummary{}, err
				}
				symDecbufOpen = true
				symLastEnd = opts.SymbolsTable.lastGroupEnd(symDecbuf)
			}
			symID, sampleIdx, err := opts.SymbolsTable.reverseLookupFrom(name, curSampleIdx, symDecbuf, symLastEnd)
			if err != nil {
				return PostingsV4EncodeSummary{}, fmt.Errorf("lookup label name symbol %q: %w", name, err)
			}
			if hasPrevSymID && symID <= prevSymID {
				return PostingsV4EncodeSummary{}, errors.New("label name symbol IDs not strictly increasing")
			}
			curSampleIdx = sampleIdx
			prevSymID = symID
			hasPrevSymID = true
			hasNameSymID = true
			nameSymID = symID
		}

		// Encode GroupHeader.
		var pageWidthCode, postWidthCode uint8
		if spanCount > 0 {
			pageWidthCode = byteWidthCode(maxPageBytes)
			postWidthCode = byteWidthCode(maxPostBytes)
		}
		var gFlags uint8
		if hasNameSymID {
			gFlags |= postingsV4FlagHasNameSymbolID
		}
		if hasUpperFences {
			gFlags |= postingsV4FlagHasUpperFences
		}
		if hasMinBound {
			gFlags |= postingsV4FlagHasMinBound
		}
		gFlags |= pageWidthCode << postingsV4FlagPageWidthShift
		gFlags |= postWidthCode << postingsV4FlagPostWidthShift
		if explicitPageCounts {
			gFlags |= postingsV4FlagExplicitCounts
		}

		var postingsStartGap uint64
		if i == 0 {
			postingsStartGap = firstPostingsOff - opts.PostingsStart
		}

		if err := bw.WriteByte(gFlags); err != nil {
			return PostingsV4EncodeSummary{}, err
		}
		if err := writeUvarintString(bw, name); err != nil {
			return PostingsV4EncodeSummary{}, err
		}
		if hasNameSymID {
			if err := writeBE32(bw, nameSymID); err != nil {
				return PostingsV4EncodeSummary{}, err
			}
		}
		if err := writeBE32(bw, uint32(groupEntries)); err != nil {
			return PostingsV4EncodeSummary{}, err
		}
		if err := writeBE32(bw, np); err != nil {
			return PostingsV4EncodeSummary{}, err
		}
		if err := writeBE32(bw, spanCount); err != nil {
			return PostingsV4EncodeSummary{}, err
		}
		if err := writeUvarint64(bw, 0); err != nil { // PageStartGap == 0
			return PostingsV4EncodeSummary{}, err
		}
		if err := writeUvarint64(bw, groupPageBytes); err != nil {
			return PostingsV4EncodeSummary{}, err
		}
		if err := writeUvarint64(bw, postingsStartGap); err != nil {
			return PostingsV4EncodeSummary{}, err
		}
		if err := writeUvarint64(bw, groupPostingsBytes); err != nil {
			return PostingsV4EncodeSummary{}, err
		}
		if err := writeUvarintString(bw, commonPrefix); err != nil {
			return PostingsV4EncodeSummary{}, err
		}
		if hasMinBound {
			if err := writeUvarintString(bw, minKeySuffix); err != nil {
				return PostingsV4EncodeSummary{}, err
			}
		}

		summary.GroupCount++
		summary.TotalSpans += spanCount
		summary.TotalUnpackedStringBytes += uint64(len(name)) + uint64(len(commonPrefix))
		if hasMinBound {
			summary.TotalUnpackedStringBytes += uint64(len(minKeySuffix))
		}
		summary.PagesEndRelOffset += groupPageBytes

		// Encode GroupSpans in 4,096-span mini-blocks.
		if spanCount > 0 {
			pageWidth := 1 << pageWidthCode
			postWidth := 1 << postWidthCode
			if np == 1 {
				if err := writeFixedWidthUint(bw, groupPageBytes, pageWidth); err != nil {
					return PostingsV4EncodeSummary{}, err
				}
				if err := writeFixedWidthUint(bw, groupPostingsBytes, postWidth); err != nil {
					return PostingsV4EncodeSummary{}, err
				}
				if hasUpperFences {
					shared := longestCommonPrefix(minKeySuffix, singlePageMaxKeySuffix)
					rem := singlePageMaxKeySuffix[shared:]
					if err := writeUvarint64(bw, uint64(shared)); err != nil {
						return PostingsV4EncodeSummary{}, err
					}
					if err := writeUvarintString(bw, rem); err != nil {
						return PostingsV4EncodeSummary{}, err
					}
					summary.TotalUnpackedStringBytes += uint64(len(singlePageMaxKeySuffix))
				}
			} else {
				sc.resetAt(spansStartPos)
				prevRefBuf = prevRefBuf[:0]
				if hasMinBound {
					prevRefBuf = append(prevRefBuf, minKeySuffix...)
				}
				var (
					curDescIdx   uint32
					descLoaded   bool
					curDescSize  uint32
					curDescPost  uint64
					curDescFence []byte
				)
				loadNextDesc := func() error {
					_, e1 := sc.readBE64() // po
					ps, e2 := sc.readBE32()
					_, e3 := sc.readBE32() // count
					fp, e4 := sc.readBE64()
					f, e5 := sc.readUvarintBytes(curDescFence[:0])
					if e1 != nil || e2 != nil || e3 != nil || e4 != nil || e5 != nil {
						return errors.New("invalid postings page descriptor")
					}
					curDescSize = ps
					curDescPost = fp
					curDescFence = f
					descLoaded = true
					return nil
				}
				if err := loadNextDesc(); err != nil {
					return PostingsV4EncodeSummary{}, err
				}

				for base := uint64(0); base < uint64(spanCount); base += postingsV4MiniBlockSize {
					bLen := uint32(min(uint64(postingsV4MiniBlockSize), uint64(spanCount)-base))
					miniBlockDescPos := sc.pos
					miniBlockDescIdx := curDescIdx
					savedSize, savedPost := curDescSize, curDescPost
					savedFence := append([]byte(nil), curDescFence...)

					// Mini-block pass 1: compute counts, page byte lengths, postings byte lengths.
					for k := range bLen {
						spanIdx := uint32(base) + k
						p0 := uint32(uint64(spanIdx) * uint64(np) / uint64(spanCount))
						p1 := uint32(uint64(spanIdx+1) * uint64(np) / uint64(spanCount))
						miniCounts[k] = p1 - p0
						spanStartPost := curDescPost
						var pBytes uint64
						for p := p0; p < p1; p++ {
							pBytes += uint64(curDescSize)
							curDescIdx++
							if curDescIdx < np {
								if err := loadNextDesc(); err != nil {
									return PostingsV4EncodeSummary{}, err
								}
							} else {
								descLoaded = false
							}
						}
						spanEndPost := groupPostingsEnd
						if descLoaded {
							spanEndPost = curDescPost
						}
						miniPageBytes[k] = pBytes
						miniPostBytes[k] = spanEndPost - spanStartPost
					}
					afterMiniPos := sc.pos
					afterMiniIdx := curDescIdx
					afterLoaded := descLoaded
					afterSize, afterPost := curDescSize, curDescPost
					afterFence := append([]byte(nil), curDescFence...)

					if explicitPageCounts {
						for k := range bLen {
							if err := writeUvarint64(bw, uint64(miniCounts[k])); err != nil {
								return PostingsV4EncodeSummary{}, err
							}
						}
					}
					for k := range bLen {
						if err := writeFixedWidthUint(bw, miniPageBytes[k], pageWidth); err != nil {
							return PostingsV4EncodeSummary{}, err
						}
					}
					for k := range bLen {
						if err := writeFixedWidthUint(bw, miniPostBytes[k], postWidth); err != nil {
							return PostingsV4EncodeSummary{}, err
						}
					}

					// Mini-block pass 2: stream front-coded fences for each span's final page.
					sc.resetAt(miniBlockDescPos)
					curDescIdx = miniBlockDescIdx
					curDescSize, curDescPost = savedSize, savedPost
					curDescFence = append(curDescFence[:0], savedFence...)
					descLoaded = true
					for k := range bLen {
						spanIdx := uint32(base) + k
						p0 := uint32(uint64(spanIdx) * uint64(np) / uint64(spanCount))
						p1 := uint32(uint64(spanIdx+1) * uint64(np) / uint64(spanCount))
						for p := p0; p < p1-1; p++ {
							curDescIdx++
							if err := loadNextDesc(); err != nil {
								return PostingsV4EncodeSummary{}, err
							}
						}
						// curDescFence is now page p1-1's fence.
						shared := longestCommonPrefixBytes(prevRefBuf, curDescFence)
						rem := curDescFence[shared:]
						if err := writeUvarint64(bw, uint64(shared)); err != nil {
							return PostingsV4EncodeSummary{}, err
						}
						if err := writeUvarintBytes(bw, rem); err != nil {
							return PostingsV4EncodeSummary{}, err
						}
						summary.TotalUnpackedStringBytes += uint64(len(curDescFence))
						prevRefBuf = append(prevRefBuf[:0], curDescFence...)

						curDescIdx++
						if curDescIdx < np {
							if err := loadNextDesc(); err != nil {
								return PostingsV4EncodeSummary{}, err
							}
						} else {
							descLoaded = false
						}
					}

					sc.resetAt(afterMiniPos)
					curDescIdx = afterMiniIdx
					descLoaded = afterLoaded
					curDescSize, curDescPost = afterSize, afterPost
					curDescFence = append(curDescFence[:0], afterFence...)
				}
			}
		}

		sc.resetAt(nextGroupDirPos)
	}

	if err := bw.Flush(); err != nil {
		return PostingsV4EncodeSummary{}, err
	}
	return summary, nil
}

// PostingsV4DecodeParams supplies validated SparseHeaderV2 fields to DecodePostingsV4Paged.
type PostingsV4DecodeParams struct {
	UncompressedLen          uint64
	Compressed               bool
	SymbolCount              uint32
	PostingsSamplingFactor   uint32
	TSDBPostingsOffset       uint64
	TSDBPostingsEndOffset    uint64
	GroupCount               uint32
	TotalSpans               uint32
	TotalUnpackedStringBytes uint64
	PagesEndRelOffset        uint64
}

// DecodePostingsV4Paged decodes SparseFormatV2 Section 2 in a single streaming pass, enforcing all
// structural invariants and applying SamplingConfig coalescing in-flight into SparsePostingsDirectoryV4.
func DecodePostingsV4Paged(
	br *bufio.Reader,
	p PostingsV4DecodeParams,
	sampling SamplingConfig,
) (*SparsePostingsDirectoryV4, map[uint32]string, uint64, error) {
	effectiveFactor := max(sampling.Factor, int(p.PostingsSamplingFactor), postingsV4MinSampleFactor)

	dir := &SparsePostingsDirectoryV4{
		postingsStart:     p.TSDBPostingsOffset,
		postingsEnd:       p.TSDBPostingsEndOffset,
		pagesEndRelOffset: p.PagesEndRelOffset,
		effectiveSampling: effectiveFactor,
	}
	if p.UncompressedLen > uint64(math.MaxInt-1) {
		return nil, nil, 0, streamencoding.ErrInvalidSize
	}
	if p.GroupCount == 0 {
		if p.UncompressedLen != 0 {
			return nil, nil, 0, streamencoding.ErrInvalidSize
		}
		return dir, map[uint32]string{}, 0, nil
	}

	const (
		minEncodedGroupBytes = 19 // flags(1) + nameLen(1) + entries/pages/spans(12) + 4*uvarint(4) + prefixLen(1)
		minEncodedSpanBytes  = 2  // pageWidth(>=1) + postWidth(>=1)
	)
	if uint64(p.GroupCount)*minEncodedGroupBytes+uint64(p.TotalSpans)*minEncodedSpanBytes > p.UncompressedLen {
		return nil, nil, 0, streamencoding.ErrInvalidSize
	}

	initGroups := int(p.GroupCount)
	initSpans := int(p.TotalSpans)
	blobCap := uint64(math.MaxInt)
	if p.UncompressedLen <= uint64(math.MaxInt)/4 {
		blobCap = max(p.UncompressedLen*4, 4096)
	}
	initBlob := int(min(p.TotalUnpackedStringBytes, blobCap))
	if p.Compressed {
		initGroups = min(initGroups, postingsV4MaxPreallocGroups)
		initSpans = min(initSpans, postingsV4MaxPreallocSpans)
		initBlob = min(initBlob, postingsV4MaxPreallocBlob)
	}

	// Coalescing only triggers on groups with spanCount > 1; when TotalSpans <= nCap and
	// effectiveFactor does not increase, no group can exceed the threshold so exact preallocation stays optimal.
	nCap := max(sampling.CardinalityThreshold/effectiveFactor, 2)
	mayCoalesce := p.TotalSpans > 1 && (effectiveFactor > int(p.PostingsSamplingFactor) ||
		(sampling.CardinalityThreshold > 0 && uint64(p.TotalSpans) > uint64(nCap)))

	dir.groups = make([]labelGroupV4, 0, initGroups)
	if mayCoalesce {
		// Every group still writes 3 blob slots (Name, CommonPrefix, MinKeySuffix);
		// span columns and stringBlob grow according to retained spans.
		dir.blobEnds = make([]uint32, 0, 3*initGroups)
	} else {
		dir.stringBlob = make([]byte, 0, initBlob)
		dir.blobEnds = make([]uint32, 0, 3*initGroups+initSpans)
		dir.spanPageRelEnds = make([]uint32, 0, initSpans)
		dir.spanPostingsRelEnds = make([]uint32, 0, initSpans)
	}

	var (
		labelNameArena strings.Builder
		nameSymEntries []nameSymEntry
		decoded        uint64
		spansRead      uint32
		totalEntries   uint64
		unpackedBytes  uint64
		curPageRel     uint64 = postingsV4HeaderLen
		curPostingsOff        = p.TSDBPostingsOffset
		prevNameSymID  uint32
		hasPrevSymID   bool

		scratchBuf     []byte
		minKeyBuf      []byte
		prevFenceBuf   []byte
		curFenceBuf    []byte
		miniPageCounts [postingsV4MiniBlockSize]uint32
		miniPageLens   [postingsV4MiniBlockSize]uint64
		miniPostLens   [postingsV4MiniBlockSize]uint64
	)

	appendBlob := func(b []byte) error {
		if uint64(len(b)) > uint64(math.MaxInt)-uint64(len(dir.stringBlob)) {
			return streamencoding.ErrInvalidSize
		}
		dir.stringBlob = append(dir.stringBlob, b...)
		end := uint64(len(dir.stringBlob))
		if len(dir.wideBlobEnds) > 0 {
			dir.wideBlobEnds = append(dir.wideBlobEnds, end)
			return nil
		}
		if end > math.MaxUint32 {
			dir.wideBlobEnds = make([]uint64, len(dir.blobEnds), len(dir.blobEnds)+1)
			for idx, v := range dir.blobEnds {
				dir.wideBlobEnds[idx] = uint64(v)
			}
			dir.blobEnds = nil
			dir.wideBlobEnds = append(dir.wideBlobEnds, end)
			return nil
		}
		dir.blobEnds = append(dir.blobEnds, uint32(end))
		return nil
	}

	appendSpan := func(pageRelEnd, postRelEnd uint64, pageCount uint32, fence []byte, remGroupSpans int) error {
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

		totalSpansSoFar := len(dir.spanPageRelEnds)
		if len(dir.widePageRelEnds) > 0 {
			totalSpansSoFar = len(dir.widePageRelEnds)
		}
		if len(dir.spanPageCounts) > 0 {
			dir.spanPageCounts = append(dir.spanPageCounts, pageCount)
		} else if pageCount > 1 {
			// Backfill all preceding PageCount == 1 spans before recording the first multi-page span.
			prevSlots := totalSpansSoFar - 1
			initCap := totalSpansSoFar
			if remGroupSpans > 0 {
				if p.Compressed {
					remGroupSpans = min(remGroupSpans, postingsV4MaxPreallocSpans)
				}
				initCap += remGroupSpans
			}
			dir.spanPageCounts = make([]uint32, totalSpansSoFar, initCap)
			for idx := range prevSlots {
				dir.spanPageCounts[idx] = 1
			}
			dir.spanPageCounts[prevSlots] = pageCount
		}
		return appendBlob(fence)
	}

	readByte := func() (byte, error) {
		if decoded >= p.UncompressedLen {
			return 0, streamencoding.ErrInvalidSize
		}
		b, err := br.ReadByte()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return 0, streamencoding.ErrInvalidSize
			}
			return 0, err
		}
		decoded++
		return b, nil
	}

	readExact := func(dst []byte) error {
		if uint64(len(dst)) > p.UncompressedLen-decoded {
			return streamencoding.ErrInvalidSize
		}
		if err := readFull(br, dst); err != nil {
			return err
		}
		decoded += uint64(len(dst))
		return nil
	}

	readBE32 := func() (uint32, error) {
		var b [4]byte
		if err := readExact(b[:]); err != nil {
			return 0, err
		}
		return binary.BigEndian.Uint32(b[:]), nil
	}

	readVarUint := func() (uint64, error) {
		v, n, err := readUvarint(br)
		if err != nil {
			return 0, err
		}
		if uint64(n) > p.UncompressedLen-decoded {
			return 0, streamencoding.ErrInvalidSize
		}
		decoded += uint64(n)
		return v, nil
	}

	readStringChecked := func(dst []byte) ([]byte, error) {
		strLen, err := readVarUint()
		if err != nil {
			return nil, err
		}
		if strLen > p.TotalUnpackedStringBytes-unpackedBytes || strLen > p.UncompressedLen-decoded {
			return nil, streamencoding.ErrInvalidSize
		}
		unpackedBytes += strLen
		dst, err = readChunkedBytes(br, dst[:0], int(strLen), p.Compressed)
		if err != nil {
			return nil, err
		}
		decoded += strLen
		return dst, nil
	}

	for g := range p.GroupCount {
		flags, err := readByte()
		if err != nil {
			return nil, nil, decoded, err
		}
		hasNameSymID := flags&postingsV4FlagHasNameSymbolID != 0
		hasUpperFences := flags&postingsV4FlagHasUpperFences != 0
		hasMinBound := flags&postingsV4FlagHasMinBound != 0
		pageWidthCode := (flags >> postingsV4FlagPageWidthShift) & 0x3
		postWidthCode := (flags >> postingsV4FlagPostWidthShift) & 0x3
		explicitPageCounts := flags&postingsV4FlagExplicitCounts != 0

		scratchBuf, err = readStringChecked(scratchBuf)
		if err != nil {
			return nil, nil, decoded, err
		}
		if hasNameSymID != (len(scratchBuf) != 0) {
			return nil, nil, decoded, errors.New("invalid group name symbol flag")
		}
		if g > 0 && yoloString(scratchBuf) <= dir.groupName(int(g-1)) {
			return nil, nil, decoded, errors.New("unsorted label groups")
		}
		if err := appendBlob(scratchBuf); err != nil {
			return nil, nil, decoded, err
		}

		if hasNameSymID {
			symID, err := readBE32()
			if err != nil {
				return nil, nil, decoded, err
			}
			if symID >= p.SymbolCount || (hasPrevSymID && symID <= prevNameSymID) {
				return nil, nil, decoded, errors.New("invalid label name symbol ID")
			}
			prevNameSymID = symID
			hasPrevSymID = true
			startOff := labelNameArena.Len()
			labelNameArena.Write(scratchBuf)
			nameSymEntries = append(nameSymEntries, nameSymEntry{
				symID: symID,
				start: startOff,
				end:   labelNameArena.Len(),
			})
		}

		grpEntries, err := readBE32()
		if err != nil {
			return nil, nil, decoded, err
		}
		grpPages, err := readBE32()
		if err != nil {
			return nil, nil, decoded, err
		}
		spanCount, err := readBE32()
		if err != nil {
			return nil, nil, decoded, err
		}
		if grpPages == 0 || grpEntries < grpPages || uint64(grpEntries) > postingsV4MaxPageEntries*uint64(grpPages) {
			return nil, nil, decoded, errors.New("invalid group entry or page count")
		}
		if uint64(grpEntries) > math.MaxUint32-totalEntries {
			return nil, nil, decoded, errors.New("too many postings entries")
		}
		totalEntries += uint64(grpEntries)

		if (spanCount == 0) != (grpEntries == 1 && hasUpperFences) {
			return nil, nil, decoded, errors.New("invalid single-value span encoding")
		}
		if spanCount == 0 {
			if grpPages != 1 || hasMinBound || explicitPageCounts || pageWidthCode != 0 || postWidthCode != 0 {
				return nil, nil, decoded, errors.New("invalid single-value group flags")
			}
		}
		if !hasUpperFences {
			if grpPages != 1 || spanCount != 1 || hasMinBound || explicitPageCounts {
				return nil, nil, decoded, errors.New("invalid unfenced single-page group")
			}
		}
		if spanCount > 0 {
			if spanCount > grpPages || spanCount > p.TotalSpans-spansRead {
				return nil, nil, decoded, streamencoding.ErrInvalidSize
			}
			spansRead += spanCount
		}

		pageStartGap, err := readVarUint()
		if err != nil {
			return nil, nil, decoded, err
		}
		if pageStartGap != 0 {
			return nil, nil, decoded, errors.New("non-zero page start gap")
		}
		groupPageBytes, err := readVarUint()
		if err != nil {
			return nil, nil, decoded, err
		}
		if groupPageBytes < postingsV4MinPageBytes*uint64(grpPages) || groupPageBytes > p.PagesEndRelOffset-curPageRel {
			return nil, nil, decoded, streamencoding.ErrInvalidSize
		}

		postingsStartGap, err := readVarUint()
		if err != nil {
			return nil, nil, decoded, err
		}
		if g == 0 {
			if postingsStartGap > p.TSDBPostingsEndOffset-curPostingsOff {
				return nil, nil, decoded, streamencoding.ErrInvalidSize
			}
			curPostingsOff += postingsStartGap
		} else if postingsStartGap != 0 {
			return nil, nil, decoded, errors.New("non-zero postings start gap")
		}

		groupPostingsBytes, err := readVarUint()
		if err != nil {
			return nil, nil, decoded, err
		}
		if groupPostingsBytes < 8*uint64(grpEntries) || groupPostingsBytes > p.TSDBPostingsEndOffset-curPostingsOff {
			return nil, nil, decoded, streamencoding.ErrInvalidSize
		}

		// CommonPrefix.
		scratchBuf, err = readStringChecked(scratchBuf)
		if err != nil {
			return nil, nil, decoded, err
		}
		if !hasUpperFences && len(scratchBuf) != 0 {
			return nil, nil, decoded, errors.New("non-empty prefix on unfenced group")
		}
		if err := appendBlob(scratchBuf); err != nil {
			return nil, nil, decoded, err
		}

		// MinKeySuffix (always occupies blob slot base+2, empty when !hasMinBound).
		minKeyBuf = minKeyBuf[:0]
		if hasMinBound {
			minKeyBuf, err = readStringChecked(minKeyBuf)
			if err != nil {
				return nil, nil, decoded, err
			}
		}
		if err := appendBlob(minKeyBuf); err != nil {
			return nil, nil, decoded, err
		}

		grpFirstPageRel := curPageRel
		curPageRel += groupPageBytes
		grpFirstPostings := curPostingsOff
		curPostingsOff += groupPostingsBytes

		retainedSpanStart := uint32(len(dir.spanPageRelEnds))
		if len(dir.widePageRelEnds) > 0 {
			retainedSpanStart = uint32(len(dir.widePageRelEnds))
		}
		var retainedSpanCount uint32

		if spanCount > 0 {
			pageWidth := 1 << pageWidthCode
			postWidth := 1 << postWidthCode
			minSpanBytes := uint64(pageWidth + postWidth)
			if explicitPageCounts {
				minSpanBytes++
			}
			if hasUpperFences {
				minSpanBytes += 2
			}
			if uint64(spanCount) > (p.UncompressedLen-decoded)/minSpanBytes {
				return nil, nil, decoded, streamencoding.ErrInvalidSize
			}

			// Determine load-time coalesced span count M.
			targetM := int(spanCount)
			if spanCount > 1 {
				downsampled := int(spanCount)
				if effectiveFactor > int(p.PostingsSamplingFactor) {
					downsampled = int(clampUint64((uint64(grpEntries)+uint64(effectiveFactor)-1)/uint64(effectiveFactor), 1, uint64(spanCount)))
				}
				targetM = min(int(spanCount), cardinalityCappedLen(downsampled, effectiveFactor, sampling.CardinalityThreshold))
			}

			if mayCoalesce && targetM > 0 {
				growSpans := targetM
				if p.Compressed {
					growSpans = min(growSpans, postingsV4MaxPreallocSpans)
				}
				if len(dir.widePageRelEnds) > 0 {
					dir.widePageRelEnds = slices.Grow(dir.widePageRelEnds, growSpans)
				} else {
					dir.spanPageRelEnds = slices.Grow(dir.spanPageRelEnds, growSpans)
				}
				if len(dir.widePostingsRelEnds) > 0 {
					dir.widePostingsRelEnds = slices.Grow(dir.widePostingsRelEnds, growSpans)
				} else {
					dir.spanPostingsRelEnds = slices.Grow(dir.spanPostingsRelEnds, growSpans)
				}
				if len(dir.wideBlobEnds) > 0 {
					dir.wideBlobEnds = slices.Grow(dir.wideBlobEnds, growSpans)
				} else {
					dir.blobEnds = slices.Grow(dir.blobEnds, growSpans)
				}
				if len(dir.spanPageCounts) > 0 {
					dir.spanPageCounts = slices.Grow(dir.spanPageCounts, growSpans)
				}
			}
			var (
				spanPageCountSum uint64
				spanPageByteSum  uint64
				spanPostByteSum  uint64
				curBucketIdx     uint64
				curBucketEnd     uint64
				bucketPages      uint32
				bucketPageRelEnd uint64
				bucketPostRelEnd uint64
			)
			if targetM > 1 {
				curBucketEnd = uint64(spanCount) / uint64(targetM)
			} else {
				curBucketEnd = uint64(spanCount)
			}
			prevFenceBuf = prevFenceBuf[:0]
			if hasMinBound {
				prevFenceBuf = append(prevFenceBuf, minKeyBuf...)
			}

			for base := uint64(0); base < uint64(spanCount); base += postingsV4MiniBlockSize {
				bLen := uint32(min(uint64(postingsV4MiniBlockSize), uint64(spanCount)-base))

				if explicitPageCounts {
					for k := range bLen {
						pc, err := readVarUint()
						if err != nil {
							return nil, nil, decoded, err
						}
						if pc == 0 || pc > uint64(grpPages)-spanPageCountSum {
							return nil, nil, decoded, streamencoding.ErrInvalidSize
						}
						spanPageCountSum += pc
						miniPageCounts[k] = uint32(pc)
					}
				} else {
					if uint64(bLen) > uint64(grpPages)-spanPageCountSum {
						return nil, nil, decoded, streamencoding.ErrInvalidSize
					}
					spanPageCountSum += uint64(bLen)
					for k := range bLen {
						miniPageCounts[k] = 1
					}
				}

				for k := range bLen {
					pLen, err := readFixedWidthUint(br, pageWidth, &decoded, p.UncompressedLen)
					if err != nil {
						return nil, nil, decoded, err
					}
					if pLen < postingsV4MinPageBytes*uint64(miniPageCounts[k]) || pLen > groupPageBytes-spanPageByteSum {
						return nil, nil, decoded, streamencoding.ErrInvalidSize
					}
					spanPageByteSum += pLen
					miniPageLens[k] = pLen
				}

				for k := range bLen {
					pLen, err := readFixedWidthUint(br, postWidth, &decoded, p.UncompressedLen)
					if err != nil {
						return nil, nil, decoded, err
					}
					if pLen < 8*uint64(miniPageCounts[k]) || pLen > groupPostingsBytes-spanPostByteSum {
						return nil, nil, decoded, streamencoding.ErrInvalidSize
					}
					spanPostByteSum += pLen
					miniPostLens[k] = pLen
				}

				for k := range bLen {
					s := base + uint64(k)
					curFenceBuf = curFenceBuf[:0]
					if hasUpperFences {
						sharedLen, err := readVarUint()
						if err != nil {
							return nil, nil, decoded, err
						}
						if sharedLen > uint64(len(prevFenceBuf)) || sharedLen > p.TotalUnpackedStringBytes-unpackedBytes {
							return nil, nil, decoded, streamencoding.ErrInvalidSize
						}
						remLen, err := readVarUint()
						if err != nil {
							return nil, nil, decoded, err
						}
						if remLen > (p.TotalUnpackedStringBytes-unpackedBytes)-sharedLen || remLen > p.UncompressedLen-decoded {
							return nil, nil, decoded, streamencoding.ErrInvalidSize
						}
						unpackedBytes += sharedLen + remLen
						curFenceBuf = append(curFenceBuf[:0], prevFenceBuf[:sharedLen]...)
						if remLen > 0 {
							remBytes, err := readChunkedBytes(br, scratchBuf[:0], int(remLen), p.Compressed)
							if err != nil {
								return nil, nil, decoded, err
							}
							decoded += remLen
							scratchBuf = remBytes
							curFenceBuf = append(curFenceBuf, remBytes...)
						}
						if s == 0 {
							if hasMinBound {
								cmp := bytes.Compare(curFenceBuf, minKeyBuf)
								if grpPages == 1 && spanCount == 1 {
									if cmp <= 0 {
										return nil, nil, decoded, errors.New("unsorted span fences")
									}
								} else if cmp < 0 {
									return nil, nil, decoded, errors.New("unsorted span fences")
								}
							}
						} else if bytes.Compare(curFenceBuf, prevFenceBuf) <= 0 {
							return nil, nil, decoded, errors.New("unsorted span fences")
						}
						prevFenceBuf = append(prevFenceBuf[:0], curFenceBuf...)
					}

					bucketPages += miniPageCounts[k]
					bucketPageRelEnd += miniPageLens[k]
					bucketPostRelEnd += miniPostLens[k]

					if s+1 == curBucketEnd {
						remGroupSpans := targetM - int(retainedSpanCount) - 1
						if err := appendSpan(bucketPageRelEnd, bucketPostRelEnd, bucketPages, curFenceBuf, remGroupSpans); err != nil {
							return nil, nil, decoded, err
						}
						retainedSpanCount++
						bucketPages = 0
						curBucketIdx++
						if curBucketIdx < uint64(targetM) {
							curBucketEnd = (curBucketIdx + 1) * uint64(spanCount) / uint64(targetM)
						}
					}
				}
			}

			if spanPageCountSum != uint64(grpPages) || spanPageByteSum != groupPageBytes || spanPostByteSum != groupPostingsBytes {
				return nil, nil, decoded, streamencoding.ErrInvalidSize
			}
		}

		var dirFlags uint8
		if hasUpperFences {
			dirFlags |= dirGroupFlagHasUpperFences
		}
		if hasMinBound {
			dirFlags |= dirGroupFlagHasMinBound
		}
		dir.groups = append(dir.groups, labelGroupV4{
			firstPageRelOffset:  grpFirstPageRel,
			endPageRelOffset:    curPageRel,
			firstPostingsOffset: grpFirstPostings,
			postingsEnd:         curPostingsOff,
			spanStart:           retainedSpanStart,
			spanCount:           retainedSpanCount,
			totalEntries:        grpEntries,
			totalPages:          grpPages,
			flags:               dirFlags,
		})
	}

	if spansRead != p.TotalSpans ||
		unpackedBytes != p.TotalUnpackedStringBytes ||
		curPageRel != p.PagesEndRelOffset ||
		curPostingsOff != p.TSDBPostingsEndOffset ||
		decoded != p.UncompressedLen {
		return nil, nil, decoded, streamencoding.ErrInvalidSize
	}

	// Build open-addressed power-of-2 group lookup table (load factor <= 0.5).
	dir.buildGroupHash()

	// Slice label names and NameSymbols from a single dedicated arena so neither retains stringBlob.
	arena := labelNameArena.String()
	dir.labelNames = make([]string, len(nameSymEntries))
	nameSymbols := make(map[uint32]string, len(nameSymEntries))
	for i, e := range nameSymEntries {
		name := arena[e.start:e.end]
		dir.labelNames[i] = name
		nameSymbols[e.symID] = name
	}

	return dir, nameSymbols, decoded, nil
}

type nameSymEntry struct {
	symID      uint32
	start, end int
}

// decodeRawV4Page validates a single raw V4 value page (CRC32C, header, starts, sorted values,
// prefix, posting offsets, and optional routing fence) without requiring a pagedPostingsTable.
func decodeRawV4Page(b []byte, expectedCount int, postingsStart, postingsEnd uint64, commonPrefix, expectedFence string, checkFence bool) (postingsPage, error) {
	if len(b) < postingsV4MinPageBytes {
		return postingsPage{}, encoding.ErrInvalidSize
	}
	if crc32.Checksum(b[:len(b)-4], castagnoliTable) != binary.BigEndian.Uint32(b[len(b)-4:]) {
		return postingsPage{}, encoding.ErrInvalidChecksum
	}
	n, nb := uint64(binary.BigEndian.Uint32(b)), uint64(binary.BigEndian.Uint32(b[4:]))
	width := uint64(b[16])
	if n == 0 || n > postingsV4MaxPageEntries || (expectedCount > 0 && n != uint64(expectedCount)) ||
		(width != 1 && width != 2 && width != 4 && width != 8) ||
		b[17] != 0 || b[18] != 0 || b[19] != 0 {
		return postingsPage{}, errors.New("invalid postings page header")
	}
	headerEnd := 20 + 4*(n+1) + width*n
	if headerEnd+nb+4 != uint64(len(b)) {
		return postingsPage{}, encoding.ErrInvalidSize
	}
	p := postingsPage{
		postingsPageDescriptor: postingsPageDescriptor{
			postingsStart: postingsStart,
			postingsEnd:   postingsEnd,
			size:          uint32(len(b)),
			count:         int(n),
			end:           expectedFence,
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
		if (i == 0 || i == p.count-1) && !strings.HasPrefix(value, commonPrefix) {
			return postingsPage{}, errors.New("unsorted postings values")
		}
		delta := p.delta(i)
		if i == 0 && (p.base != postingsStart || delta != 0) || i > 0 && (delta <= prevDelta || delta-prevDelta < 8) {
			return postingsPage{}, errors.New("postings offsets do not match page bounds")
		}
		if delta > math.MaxUint64-p.base || p.base+delta < postingsStart || postingsEnd < 8 || p.base+delta > postingsEnd-8 {
			return postingsPage{}, errors.New("postings offset outside postings section")
		}
		prevStart = next
		prevValue = value
		prevDelta = delta
	}
	if checkFence && p.value(p.count - 1)[len(commonPrefix):] != expectedFence {
		return postingsPage{}, errors.New("postings page does not match routing")
	}
	return p, nil
}

// VerifyPPOT0002HeaderAndDirectoryCRC validates a PPOT0002 table header and root directory CRC32C
// (used by VerifyOnLoad on local BinaryFormatV1 index-header files).
func VerifyPPOT0002HeaderAndDirectoryCRC(ctx context.Context, factory streamencoding.DecbufFactory, local, origin, postingsEnd uint64) error {
	var size uint64
	if sized, ok := factory.(interface {
		Size(context.Context) (int, error)
	}); ok {
		n, err := sized.Size(ctx)
		if err != nil {
			return err
		}
		if n < 0 {
			return encoding.ErrInvalidSize
		}
		size = uint64(n)
	} else {
		d := factory.NewRawDecbuf(ctx)
		if d.Err() != nil {
			err := d.Err()
			_ = d.Close()
			return err
		}
		size = uint64(d.Len())
		if err := d.Close(); err != nil {
			return err
		}
	}
	if local > size || origin > math.MaxInt || size-local > math.MaxInt-origin || postingsEnd != origin {
		return encoding.ErrInvalidSize
	}
	src := &pagedSource{factory: factory, origin: origin, local: local}
	h, err := src.read(ctx, origin, postingsV4HeaderLen)
	if err != nil {
		return err
	}
	dirOff, dirSize, err := ReadPPOT0002Header(h, origin, size-local+origin)
	if err != nil {
		return err
	}
	// Stream directory CRC in bounded chunks.
	hasher := crc32.New(castagnoliTable)
	const chunkBytes = 64 << 10
	buf := make([]byte, min(dirSize, chunkBytes))
	var pos uint64
	bodyEnd := dirSize - 4
	for pos < bodyEnd {
		if err := ctx.Err(); err != nil {
			return err
		}
		step := min(uint64(len(buf)), bodyEnd-pos)
		if err := src.readInto(ctx, buf[:step], dirOff+pos); err != nil {
			return err
		}
		_, _ = hasher.Write(buf[:step])
		pos += step
	}
	var crcBuf [4]byte
	if err := src.readInto(ctx, crcBuf[:], dirOff+bodyEnd); err != nil {
		return err
	}
	if hasher.Sum32() != binary.BigEndian.Uint32(crcBuf[:]) {
		return encoding.ErrInvalidChecksum
	}
	return nil
}

// readerAtScanner streams sequentially from an io.ReaderAt bounded by end using a fixed buffer.
type readerAtScanner struct {
	r      io.ReaderAt
	end    uint64
	pos    uint64
	buf    [32 * 1024]byte
	bufOff uint64
	bufLen int
}

func newReaderAtScanner(r io.ReaderAt, end uint64) *readerAtScanner {
	return &readerAtScanner{r: r, end: end}
}

func (s *readerAtScanner) remaining() uint64 {
	return s.end - s.pos
}

func (s *readerAtScanner) resetAt(pos uint64) {
	s.pos = pos
}

func (s *readerAtScanner) ensureBuffered(n int) ([]byte, error) {
	if uint64(n) > s.end-s.pos {
		return nil, encoding.ErrInvalidSize
	}
	if s.pos >= s.bufOff && s.pos+uint64(n) <= s.bufOff+uint64(s.bufLen) {
		rel := int(s.pos - s.bufOff)
		return s.buf[rel : rel+n], nil
	}
	toRead := int(min(uint64(len(s.buf)), s.end-s.pos))
	if toRead < n {
		return nil, encoding.ErrInvalidSize
	}
	got, err := s.r.ReadAt(s.buf[:toRead], int64(s.pos))
	if got < n {
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		return nil, encoding.ErrInvalidSize
	}
	s.bufOff = s.pos
	s.bufLen = got
	return s.buf[:n], nil
}

func (s *readerAtScanner) readByte() (byte, error) {
	b, err := s.ensureBuffered(1)
	if err != nil {
		return 0, err
	}
	s.pos++
	return b[0], nil
}

func (s *readerAtScanner) readBE32() (uint32, error) {
	b, err := s.ensureBuffered(4)
	if err != nil {
		return 0, err
	}
	s.pos += 4
	return binary.BigEndian.Uint32(b), nil
}

func (s *readerAtScanner) readBE64() (uint64, error) {
	b, err := s.ensureBuffered(8)
	if err != nil {
		return 0, err
	}
	s.pos += 8
	return binary.BigEndian.Uint64(b), nil
}

func (s *readerAtScanner) readUvarint() (uint64, error) {
	var x uint64
	var shift uint
	for i := range binary.MaxVarintLen64 {
		b, err := s.readByte()
		if err != nil {
			return 0, err
		}
		if b < 0x80 {
			if i == binary.MaxVarintLen64-1 && b > 1 {
				return 0, encoding.ErrInvalidSize
			}
			return x | uint64(b)<<shift, nil
		}
		x |= uint64(b&0x7f) << shift
		shift += 7
	}
	return 0, encoding.ErrInvalidSize
}

func (s *readerAtScanner) readUvarintBytes(dst []byte) ([]byte, error) {
	length, err := s.readUvarint()
	if err != nil {
		return nil, err
	}
	if length > s.end-s.pos || length > uint64(math.MaxInt) {
		return nil, encoding.ErrInvalidSize
	}
	if length == 0 {
		return dst[:0], nil
	}
	if length <= uint64(len(s.buf)) {
		b, err := s.ensureBuffered(int(length))
		if err != nil {
			return nil, err
		}
		s.pos += length
		return append(dst[:0], b...), nil
	}
	dst = make([]byte, int(length))
	got, err := s.r.ReadAt(dst, int64(s.pos))
	if got != len(dst) {
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		return nil, encoding.ErrInvalidSize
	}
	s.pos += length
	return dst, nil
}

func (s *readerAtScanner) skipUvarintBytes() error {
	length, err := s.readUvarint()
	if err != nil {
		return err
	}
	if length > s.end-s.pos {
		return encoding.ErrInvalidSize
	}
	s.pos += length
	return nil
}

func verifyReaderAtCRC32C(ctx context.Context, r io.ReaderAt, size uint64) (uint32, error) {
	if size < 4 {
		return 0, encoding.ErrInvalidSize
	}
	hasher := crc32.New(castagnoliTable)
	buf := make([]byte, min(size, 64<<10))
	bodyEnd := size - 4
	var pos uint64
	for pos < bodyEnd {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		step := int(min(uint64(len(buf)), bodyEnd-pos))
		got, err := r.ReadAt(buf[:step], int64(pos))
		if got != step {
			if err != nil && !errors.Is(err, io.EOF) {
				return 0, err
			}
			return 0, encoding.ErrInvalidSize
		}
		_, _ = hasher.Write(buf[:step])
		pos += uint64(step)
	}
	var crcBuf [4]byte
	got, err := r.ReadAt(crcBuf[:], int64(bodyEnd))
	if got != 4 {
		if err != nil && !errors.Is(err, io.EOF) {
			return 0, err
		}
		return 0, encoding.ErrInvalidSize
	}
	expected := binary.BigEndian.Uint32(crcBuf[:])
	if hasher.Sum32() != expected {
		return 0, encoding.ErrInvalidChecksum
	}
	return expected, nil
}

func peekNextGroupFirstPosting(sc *readerAtScanner) (uint64, error) {
	if err := sc.skipUvarintBytes(); err != nil { // name
		return 0, errors.New("invalid postings group")
	}
	if err := sc.skipUvarintBytes(); err != nil { // prefix
		return 0, errors.New("invalid postings group")
	}
	np, err := sc.readBE32()
	if err != nil || np == 0 {
		return 0, errors.New("invalid postings group")
	}
	if _, err := sc.readBE64(); err != nil { // po
		return 0, errors.New("invalid postings page descriptor")
	}
	if _, err := sc.readBE32(); err != nil { // ps
		return 0, errors.New("invalid postings page descriptor")
	}
	if _, err := sc.readBE32(); err != nil { // count
		return 0, errors.New("invalid postings page descriptor")
	}
	firstPosting, err := sc.readBE64()
	if err != nil {
		return 0, errors.New("invalid postings page descriptor")
	}
	return firstPosting, nil
}

func readSecondDescriptorFirstPosting(sc *readerAtScanner) (uint64, error) {
	// Skip descriptor 0 (po 8B + ps 4B + count 4B + firstPosting 8B + fence uvarintBytes).
	if sc.remaining() < 24 {
		return 0, errors.New("invalid postings page descriptor")
	}
	sc.pos += 24
	if err := sc.skipUvarintBytes(); err != nil {
		return 0, errors.New("invalid postings page descriptor")
	}
	// Descriptor 1: skip po 8B + ps 4B + count 4B, read firstPosting 8B.
	if sc.remaining() < 24 {
		return 0, errors.New("invalid postings page descriptor")
	}
	sc.pos += 16
	return sc.readBE64()
}

func computeCoalescedWidths(sc *readerAtScanner, np, spanCount uint32, groupPostingsEnd uint64) (maxPageBytes, maxPostBytes uint64, err error) {
	var (
		curDescIdx  uint32
		curDescSize uint32
		curDescPost uint64
		descLoaded  bool
	)
	loadDesc := func() error {
		_, e1 := sc.readBE64()
		ps, e2 := sc.readBE32()
		_, e3 := sc.readBE32()
		fp, e4 := sc.readBE64()
		e5 := sc.skipUvarintBytes()
		if e1 != nil || e2 != nil || e3 != nil || e4 != nil || e5 != nil {
			return errors.New("invalid postings page descriptor")
		}
		curDescSize = ps
		curDescPost = fp
		descLoaded = true
		return nil
	}
	if err := loadDesc(); err != nil {
		return 0, 0, err
	}
	for s := range spanCount {
		p0 := uint32(uint64(s) * uint64(np) / uint64(spanCount))
		p1 := uint32(uint64(s+1) * uint64(np) / uint64(spanCount))
		startPost := curDescPost
		var pBytes uint64
		for p := p0; p < p1; p++ {
			pBytes += uint64(curDescSize)
			curDescIdx++
			if curDescIdx < np {
				if err := loadDesc(); err != nil {
					return 0, 0, err
				}
			} else {
				descLoaded = false
			}
		}
		endPost := groupPostingsEnd
		if descLoaded {
			endPost = curDescPost
		}
		maxPageBytes = max(maxPageBytes, pBytes)
		maxPostBytes = max(maxPostBytes, endPost-startPost)
	}
	return maxPageBytes, maxPostBytes, nil
}

func readChunkedBytes(r io.Reader, dst []byte, n int, incremental bool) ([]byte, error) {
	if n == 0 {
		return dst[:0], nil
	}
	if !incremental || n <= maxReusableSymbolCap {
		if cap(dst) < n {
			dst = make([]byte, n)
		} else {
			dst = dst[:n]
		}
		if err := readFull(r, dst); err != nil {
			return nil, err
		}
		return dst, nil
	}
	return readSymbolBytes(r, dst[:0], n)
}

func readFixedWidthUint(br *bufio.Reader, width int, decoded *uint64, limit uint64) (uint64, error) {
	if uint64(width) > limit-*decoded {
		return 0, streamencoding.ErrInvalidSize
	}
	var v uint64
	for range width {
		c, err := br.ReadByte()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return 0, streamencoding.ErrInvalidSize
			}
			return 0, err
		}
		v = (v << 8) | uint64(c)
	}
	*decoded += uint64(width)
	return v, nil
}

func writeFixedWidthUint(bw *bufio.Writer, v uint64, width int) error {
	var b [8]byte
	switch width {
	case 1:
		b[0] = byte(v)
	case 2:
		binary.BigEndian.PutUint16(b[:2], uint16(v))
	case 4:
		binary.BigEndian.PutUint32(b[:4], uint32(v))
	default:
		binary.BigEndian.PutUint64(b[:8], v)
	}
	_, err := bw.Write(b[:width])
	return err
}

func writeBE32(bw *bufio.Writer, v uint32) error {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	_, err := bw.Write(b[:])
	return err
}

func writeUvarint64(bw *bufio.Writer, v uint64) error {
	var b [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(b[:], v)
	_, err := bw.Write(b[:n])
	return err
}

func writeUvarintString(bw *bufio.Writer, s string) error {
	if err := writeUvarint64(bw, uint64(len(s))); err != nil {
		return err
	}
	_, err := bw.WriteString(s)
	return err
}

func writeUvarintBytes(bw *bufio.Writer, b []byte) error {
	if err := writeUvarint64(bw, uint64(len(b))); err != nil {
		return err
	}
	_, err := bw.Write(b)
	return err
}

func byteWidthCode(maxVal uint64) uint8 {
	switch {
	case maxVal <= math.MaxUint8:
		return 0
	case maxVal <= math.MaxUint16:
		return 1
	case maxVal <= math.MaxUint32:
		return 2
	default:
		return 3
	}
}

func longestCommonPrefix(a, b string) int {
	n := min(len(a), len(b))
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

func longestCommonPrefixBytes(a, b []byte) int {
	n := min(len(a), len(b))
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

func clampUint64(v, lo, hi uint64) uint64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// entryRangeFromFramed converts a raw TSDB framed posting range [start, end) to index.Range
// by stripping the 4-byte length prefix and 4-byte trailing CRC32C.
func entryRangeFromFramed(start, end, postingsEnd uint64) (index.Range, error) {
	if start > math.MaxInt64-4 || end < start || end-start < 8 || end > postingsEnd {
		return index.Range{}, encoding.ErrInvalidSize
	}
	return index.Range{Start: int64(start) + 4, End: int64(end) - 4}, nil
}
