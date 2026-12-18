// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/chunks"
	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/exemplars"
	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/labels"
)

// Head snapshot magics, one per layout version.
var (
	snapshotMagic = []byte("MIMIRHS8")
	// With each label's name and value as strings, instead of the stored labels and the names they first use.
	snapshotV7Magic = []byte("MIMIRHS7")
	// With each shard's chunk files before its series, a series count instead of a stream, the tenants' times before
	// their series, and without a checkpoint or the engine's state.
	snapshotV6Magic = []byte("MIMIRHS6")
	// Without cold blocks.
	snapshotV5Magic = []byte("MIMIRHS5")
	// Without the emulated Go head's truncations and non-owned evictions.
	snapshotV4Magic = []byte("MIMIRHS4")
	// Without chunk out-of-order flags, the native histogram flag, or histograms in the open
	// out-of-order chunk.
	snapshotV3Magic = []byte("MIMIRHS3")
	// Also without the head max time and metadata timestamps, and with exemplars kept per series.
	snapshotLegacyMagic = []byte("MIMIRHS2")
)

const snapshotFileName = "snapshot"

// SnapshotOffset is the Kafka position a head snapshot covers for one cluster.
type SnapshotOffset struct {
	Offset      int64
	HasOffset   bool
	TimestampMs int64
}

// Restored is a store restored from a head snapshot, with the positions it covers.
type Restored struct {
	Store   *Store
	Offsets []SnapshotOffset
	// Set when the snapshot was written while ingestion went on: what to replay from for the head to be whole again.
	Checkpoint []byte
	// The engine's state the snapshot was written with, nil when it was written without one.
	EngineState []byte
}

// snapshotPlan is what a head snapshot holds beside the store, and how it is written.
type snapshotPlan struct {
	migration   *migrationIO
	offsets     []SnapshotOffset
	checkpoint  []byte
	engineState []byte
	// Called between batches of series and after each shard, with no shard locked, with how many series were written
	// since the last call; an error aborts the snapshot.
	pace func(series int) error
	// Told how long the snapshot waited for its writes to reach the disk, which is no work to pace: counted as work, a
	// round of many small tenants paced by their fsyncs took ten times their fsyncs, longer than an interval with enough
	// of them, and saved no CPU.
	waited func(time.Duration)
}

// snapshotBatch is how many series a snapshot writes with a shard locked: appends to the shard wait for it.
const snapshotBatch = 1024

type snapshotWriter struct {
	labelScratch []byte
	out          io.Writer
	buf          []byte
	// The checksum covers buf up to here: a snapshot writes a few bytes at a time, and crc32 only takes its fast path
	// for a buffer's worth at once.
	checksummed int
	crc         uint32
	scratch     [8]byte
	// The name ids the snapshot has written the names of.
	named []bool
	// Reused for each series, which a snapshot would otherwise allocate for.
	metas    []ChunkMeta
	appender []byte
	// A series' open histogram samples, as they are written: how many so far, and the last one marshaled.
	histograms int
	marshaled  []byte
}

// snapshotWriters are the writers of the snapshots written last: a round of snapshots of many small tenants allocated
// a buffer for each, which the garbage collector then had to catch up with while the round went on.
var snapshotWriters sync.Pool

func newSnapshotWriter(out io.Writer) *snapshotWriter {
	if w, ok := snapshotWriters.Get().(*snapshotWriter); ok {
		w.out = out
		return w
	}
	return &snapshotWriter{out: out, buf: make([]byte, 0, 1<<20)}
}

// release returns the writer's buffers for the next snapshot.
func (w *snapshotWriter) release() {
	*w = snapshotWriter{buf: w.buf[:0], labelScratch: w.labelScratch[:0], named: w.named[:0], metas: w.metas[:0], appender: w.appender[:0]}
	snapshotWriters.Put(w)
}

func (w *snapshotWriter) write(bytes []byte) error {
	if len(bytes) > cap(w.buf) {
		// Written as they are, like an engine state with a hash of every series of every block: appended, they
		// would grow the buffer to their size, for as long as the writer is reused.
		if err := w.flush(); err != nil {
			return err
		}
		w.crc = crc32.Update(w.crc, crc32.IEEETable, bytes)
		_, err := w.out.Write(bytes)
		return err
	}
	if err := w.makeRoom(len(bytes)); err != nil {
		return err
	}
	w.buf = append(w.buf, bytes...)
	return nil
}

func (w *snapshotWriter) makeRoom(size int) error {
	if len(w.buf)+size > cap(w.buf) && len(w.buf) > 0 {
		return w.flush()
	}
	return nil
}

func (w *snapshotWriter) checksumBuffered() {
	w.crc = crc32.Update(w.crc, crc32.IEEETable, w.buf[w.checksummed:])
	w.checksummed = len(w.buf)
}

// unchecksummed writes the bytes around what the checksum covers: the magic and the checksum itself.
func (w *snapshotWriter) unchecksummed(bytes []byte) {
	w.checksumBuffered()
	w.buf = append(w.buf, bytes...)
	w.checksummed = len(w.buf)
}

func (w *snapshotWriter) checksum() uint32 {
	w.checksumBuffered()
	return w.crc
}

func (w *snapshotWriter) flush() error {
	w.checksumBuffered()
	_, err := w.out.Write(w.buf)
	w.buf, w.checksummed = w.buf[:0], 0
	return err
}

func (w *snapshotWriter) u8(value uint8) error {
	w.scratch[0] = value
	return w.write(w.scratch[:1])
}

func (w *snapshotWriter) u32(value uint32) error {
	binary.LittleEndian.PutUint32(w.scratch[:4], value)
	return w.write(w.scratch[:4])
}

func (w *snapshotWriter) u64(value uint64) error {
	binary.LittleEndian.PutUint64(w.scratch[:8], value)
	return w.write(w.scratch[:8])
}

func (w *snapshotWriter) i64(value int64) error {
	return w.u64(uint64(value))
}

func (w *snapshotWriter) length(n int) error {
	if n > math.MaxUint32 {
		return errors.New("head snapshot collection exceeds u32")
	}
	return w.u32(uint32(n))
}

func (w *snapshotWriter) bytes(bytes []byte) error {
	if err := w.length(len(bytes)); err != nil {
		return err
	}
	return w.write(bytes)
}

func (w *snapshotWriter) str(s string) error {
	if err := w.length(len(s)); err != nil {
		return err
	}
	if err := w.makeRoom(len(s)); err != nil {
		return err
	}
	w.buf = append(w.buf, s...)
	return nil
}

// optionalBytes tells nil from empty.
func (w *snapshotWriter) optionalBytes(bytes []byte) error {
	if bytes == nil {
		return w.u8(0)
	}
	if err := w.u8(1); err != nil {
		return err
	}
	return w.bytes(bytes)
}

func (w *snapshotWriter) uvarint(value uint64) error {
	return w.write(binary.AppendUvarint(w.scratch[:0], value))
}

// labels writes the names of the ids the labels are the first to use, then the labels as they are stored: spelling
// out every name and value was most of a snapshot's size, and of the time it took.
func (w *snapshotWriter) labels(stored labels.Labels) error {
	unnamed := 0
	stored.RangeNameIDs(func(id uint32) bool {
		if int(id) >= len(w.named) || !w.named[id] {
			unnamed++
		}
		return true
	})
	if err := w.uvarint(uint64(unnamed)); err != nil {
		return err
	}
	if unnamed > 0 {
		names := labels.TakeSnapshot()
		var err error
		stored.RangeNameIDs(func(id uint32) bool {
			if int(id) >= len(w.named) {
				w.named = append(w.named, make([]bool, int(id)+1-len(w.named))...)
			}
			if w.named[id] {
				return true
			}
			w.named[id] = true
			err = errors.Join(w.uvarint(uint64(id)), w.str(names.Name(id)))
			return err == nil
		})
		if err != nil {
			return err
		}
	}
	w.labelScratch = stored.AppendCanonical(w.labelScratch[:0])
	if err := w.uvarint(uint64(len(w.labelScratch))); err != nil {
		return err
	}
	return w.write(w.labelScratch)
}

// writeSnapshot writes a shard's series a batch at a time, with the shard read-locked for each batch only. Without
// ingestion, that is the head as it is. With ingestion going on, every series is at least as recent as when the
// snapshot started, which a replay from then on completes; the caller keeps series from being removed meanwhile, which
// would move the others in their groups.
func (s *Store) writeSnapshot(plan snapshotPlan) error {
	shardDirectory := s.shards[0].disk.Directory()
	if shardDirectory == "" {
		return errors.New("head snapshots need a chunk directory")
	}
	directory := filepath.Dir(shardDirectory)
	// The files dropped from now on may be in this snapshot.
	removable := s.pendingRemovalCount()
	temporary := filepath.Join(directory, snapshotFileName+".tmp")
	file, err := os.Create(temporary)
	if err != nil {
		return fmt.Errorf("create head snapshot %s: %w", temporary, err)
	}
	var out io.Writer = file
	if plan.migration != nil {
		out = migrationWriter{file, plan.migration}
	}
	w := newSnapshotWriter(out)
	defer w.release()
	w.unchecksummed(snapshotMagic)
	err = s.writeSnapshotBody(w, plan)
	if err == nil {
		s.exemplarsLock.Lock()
		err = writeExemplars(w, s.tenantID, s.exemplars)
		s.exemplarsLock.Unlock()
	}
	if err == nil {
		w.unchecksummed(binary.LittleEndian.AppendUint32(w.scratch[:0], w.checksum()))
		err = w.flush()
	}
	if err == nil {
		started := time.Now()
		err = file.Sync()
		plan.wait(time.Since(started))
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(temporary)
		return fmt.Errorf("write head snapshot: %w", err)
	}
	if err := os.Rename(temporary, filepath.Join(directory, snapshotFileName)); err != nil {
		return err
	}
	started := time.Now()
	if err := syncDirectory(directory); err != nil {
		return err
	}
	plan.wait(time.Since(started))
	s.removePending(removable)
	return nil
}

func syncDirectory(directory string) error {
	dir, err := os.Open(directory)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func (s *Store) writeSnapshotBody(w *snapshotWriter, plan snapshotPlan) error {
	if err := w.length(len(plan.offsets)); err != nil {
		return err
	}
	for _, offset := range plan.offsets {
		value := int64(math.MinInt64)
		if offset.HasOffset {
			value = offset.Offset
		}
		if err := w.i64(value); err != nil {
			return err
		}
		if err := w.i64(offset.TimestampMs); err != nil {
			return err
		}
	}
	if err := errors.Join(w.optionalBytes(plan.checkpoint), w.optionalBytes(plan.engineState)); err != nil {
		return err
	}
	if err := w.length(len(s.shards)); err != nil {
		return err
	}
	for _, shard := range s.shards {
		if err := writeShard(w, shard, s.tenantID, plan); err != nil {
			return err
		}
	}
	return nil
}

// Chunk files follow the series so every referenced chunk has been written.
func (plan snapshotPlan) wait(waited time.Duration) {
	if plan.waited != nil {
		plan.waited(waited)
	}
}

func writeShard(w *snapshotWriter, shard *shardState, tenantID string, plan snapshotPlan) error {
	pace := plan.pace
	t := shard.tenant.Load()
	count := 0
	if t != nil {
		count = 1
	}
	if err := w.length(count); err != nil {
		return err
	}
	if t != nil {
		if err := w.str(tenantID); err != nil {
			return err
		}
		// An append while the series are written can raise the max time with a sample of a series already written,
		// which the replay of the records after the checkpoint must accept again.
		shard.RLock()
		maxTime := t.maxTime
		shard.RUnlock()
		if err := writeTenantSeries(w, shard, pace); err != nil {
			return err
		}
		shard.RLock()
		err := writeTenantState(w, t, maxTime)
		shard.RUnlock()
		if err != nil {
			return err
		}
	}
	shard.RLock()
	sync := shard.disk.Syncer()
	err := writeShardFiles(w, shard)
	shard.RUnlock()
	if err == nil {
		started := time.Now()
		err = sync()
		plan.wait(time.Since(started))
	}
	if err == nil && pace != nil {
		err = pace(0)
	}
	return err
}

// writeTenantSeries writes the tenant's series in the shard, each after a 1, then a 0. A batch ends at a series, and
// the next one starts at the position after it: series don't move while none is removed.
func writeTenantSeries(w *snapshotWriter, shard *shardState, pace func(series int) error) error {
	group, position := 0, 0
	timer := startReadTimer(phaseSnapshot)
	for {
		shard.RLock()
		at := timer.held()
		groups := shard.tenant.Load().series.groups
		var err error
		written := 0
		for err == nil && written < snapshotBatch && group < len(groups) {
			entries := groups[group].entries
			if position >= len(entries) {
				group, position = group+1, 0
				continue
			}
			if err = w.u8(1); err == nil {
				err = writeSeries(w, &entries[position])
			}
			position++
			written++
		}
		done := group >= len(groups)
		timer.release(at)
		shard.RUnlock()
		if err == nil && done {
			err = w.u8(0)
		}
		// The last batch too: a shard with less than a batch of series would otherwise never pause.
		if err == nil && pace != nil {
			err = pace(written)
		}
		if err != nil || done {
			return err
		}
	}
}

// writeTenantState writes the tenant's times and metadata, after its series: appends moved its min time on while those
// were written. maxTime is the head's max time from before its series.
func writeTenantState(w *snapshotWriter, t *tenant, maxTime int64) error {
	// A restarted Go head resumes from its WAL with its min time and evictions.
	if err := errors.Join(w.i64(maxTime), w.i64(t.headMin), w.i64(t.truncatedTo), w.i64(t.minTime)); err != nil {
		return err
	}
	total := 0
	for _, set := range t.metadata {
		total += len(set)
	}
	if err := w.length(total); err != nil {
		return err
	}
	for _, name := range sortedFamilies(t) {
		set := t.metadata[name]
		keys := make([]metadataKey, 0, len(set))
		for key := range set {
			keys = append(keys, key)
		}
		slices.SortFunc(keys, compareMetadataKeys)
		for _, key := range keys {
			entry := set[key]
			encoded, err := entry.metadata.Marshal()
			if err != nil {
				return err
			}
			if err := errors.Join(w.bytes(encoded), w.i64(entry.seenMs)); err != nil {
				return err
			}
		}
	}
	return nil
}

// writeShardFiles writes the shard's chunk files, then its cold blocks: the next id, and the ids of the blocks the
// store keeps, which are already on disk.
func writeShardFiles(w *snapshotWriter, shard *shardState) error {
	files, nextSequence := shard.disk.State()
	if err := w.u32(nextSequence); err != nil {
		return err
	}
	if err := w.length(len(files)); err != nil {
		return err
	}
	for _, file := range files {
		if err := errors.Join(w.u32(file.Sequence), w.u64(file.Written), w.i64(file.MaxTime)); err != nil {
			return err
		}
	}
	if err := w.u64(shard.cold.nextID); err != nil {
		return err
	}
	if err := w.length(len(shard.cold.blocks)); err != nil {
		return err
	}
	for _, block := range shard.cold.blocks {
		if err := w.u64(block.id); err != nil {
			return err
		}
	}
	return nil
}

func sortedFamilies(t *tenant) []string {
	names := make([]string, 0, len(t.metadata))
	for name := range t.metadata {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func boolByte(value bool) uint8 {
	if value {
		return 1
	}
	return 0
}

func writeSeries(w *snapshotWriter, entry *seriesEntry) error {
	series := &entry.series
	if err := w.labels(entry.labels); err != nil {
		return err
	}
	if err := errors.Join(w.i64(series.lastIngestedMs), w.u32(series.lastBucketCount),
		w.u8(boolByte(series.nativeHistogram)), w.u8(boolByte(series.headEvicted)), w.u32(series.nonOwnedSinceS)); err != nil {
		return err
	}
	w.metas = series.chunks.appendTo(w.metas[:0])
	metas := w.metas
	if err := w.length(len(metas)); err != nil {
		return err
	}
	for _, chunk := range metas {
		if err := errors.Join(w.u64(chunk.Ref), w.i64(chunk.MinTime), w.i64(chunk.MaxTime), w.u32(chunk.Len),
			w.u8(chunk.Encoding), w.u8(boolByte(chunk.OutOfOrder))); err != nil {
			return err
		}
	}
	if fh := series.floatHead; fh != nil {
		if err := errors.Join(w.u8(1), w.i64(fh.minTime), w.i64(fh.nextAt)); err != nil {
			return err
		}
		w.appender = fh.appender.AppendState(w.appender[:0])
		if err := w.write(w.appender); err != nil {
			return err
		}
	} else if err := w.u8(0); err != nil {
		return err
	}
	if head := series.histogram(); head == nil {
		if err := w.length(0); err != nil {
			return err
		}
	} else if err := head.RangeSamples(func(count int, sample *mimirpb.Histogram) error {
		// Each sample is decoded into the last one's memory and marshaled into the same buffer: decoding them all
		// first was most of what writing a snapshot allocated.
		if w.histograms == 0 {
			if err := w.length(count); err != nil {
				return err
			}
		}
		w.histograms++
		size := sample.Size()
		w.marshaled = slices.Grow(w.marshaled[:0], size)[:size]
		if _, err := sample.MarshalToSizedBuffer(w.marshaled); err != nil {
			return err
		}
		return w.bytes(w.marshaled)
	}); err != nil {
		return err
	}
	if series.histogram() != nil && w.histograms == 0 {
		// A chunk without samples is still written as one.
		if err := w.length(0); err != nil {
			return err
		}
	}
	w.histograms = 0
	if err := w.i64(series.histogramNextAtValue()); err != nil {
		return err
	}
	if err := w.length(len(series.ooo())); err != nil {
		return err
	}
	for _, sample := range series.ooo() {
		if err := w.i64(sample.T); err != nil {
			return err
		}
		if sample.H == nil {
			if err := errors.Join(w.u8(0), w.u64(math.Float64bits(sample.F))); err != nil {
				return err
			}
			continue
		}
		encoded, err := sample.H.Marshal()
		if err != nil {
			return err
		}
		if err := errors.Join(w.u8(1), w.bytes(encoded)); err != nil {
			return err
		}
	}
	return nil
}

// writeExemplars writes exemplars in insertion order, so a restore evicts in the same order.
func writeExemplars(w *snapshotWriter, tenantID string, storage *exemplars.TenantExemplars[labels.Labels]) error {
	if storage == nil {
		return w.length(0)
	}
	if err := w.length(1); err != nil {
		return err
	}
	if err := errors.Join(w.str(tenantID), w.u64(uint64(storage.Capacity()))); err != nil {
		return err
	}
	entries := storage.InInsertionOrder()
	if err := w.length(len(entries)); err != nil {
		return err
	}
	for _, entry := range entries {
		if err := errors.Join(w.u64(entry.SeriesID), w.labels(entry.Labels)); err != nil {
			return err
		}
		exemplar := fromExemplar(&entry.Exemplar)
		encoded, err := exemplar.Marshal()
		if err != nil {
			return err
		}
		if err := w.bytes(encoded); err != nil {
			return err
		}
	}
	return nil
}

type snapshotReader struct {
	r       *bufio.Reader
	hasher  hash.Hash32
	scratch [8]byte
	version int
	// The names of the ids the snapshot's labels use, by the ids of the process that wrote it.
	names []string
}

func (r *snapshotReader) ReadByte() (byte, error) {
	b, err := r.u8()
	return b, err
}

func (r *snapshotReader) uvarint(maximum uint64) (uint64, error) {
	value, err := binary.ReadUvarint(r)
	if err != nil {
		return 0, err
	}
	if value > maximum {
		return 0, fmt.Errorf("head snapshot value %d exceeds %d", value, maximum)
	}
	return value, nil
}

func (r *snapshotReader) Read(bytes []byte) (int, error) {
	n, err := r.r.Read(bytes)
	r.hasher.Write(bytes[:n])
	return n, err
}

func (r *snapshotReader) array(n int) ([]byte, error) {
	if _, err := io.ReadFull(r, r.scratch[:n]); err != nil {
		return nil, err
	}
	return r.scratch[:n], nil
}

func (r *snapshotReader) u8() (uint8, error) {
	b, err := r.array(1)
	if err != nil {
		return 0, err
	}
	return b[0], nil
}

func (r *snapshotReader) u32() (uint32, error) {
	b, err := r.array(4)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(b), nil
}

func (r *snapshotReader) u64() (uint64, error) {
	b, err := r.array(8)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(b), nil
}

func (r *snapshotReader) i64() (int64, error) {
	value, err := r.u64()
	return int64(value), err
}

func (r *snapshotReader) count(maximum uint32) (int, error) {
	count, err := r.u32()
	if err != nil {
		return 0, err
	}
	if count > maximum {
		return 0, fmt.Errorf("head snapshot collection exceeds %d entries", maximum)
	}
	return int(count), nil
}

func (r *snapshotReader) readBytes() ([]byte, error) {
	n, err := r.count(64 * 1024 * 1024)
	if err != nil {
		return nil, err
	}
	bytes := make([]byte, n)
	if _, err := io.ReadFull(r, bytes); err != nil {
		return nil, err
	}
	return bytes, nil
}

// optionalBytes has no limit but the format's: the engine's state has a hash for every series of every block, which is
// more than any other field holds.
func (r *snapshotReader) optionalBytes() ([]byte, error) {
	present, err := r.u8()
	if err != nil || present == 0 {
		return nil, err
	}
	n, err := r.count(math.MaxUint32)
	if err != nil {
		return nil, err
	}
	// Grown as it is read, so a corrupt length runs out of snapshot before it allocates that much.
	var buf bytes.Buffer
	if _, err := io.CopyN(&buf, r, int64(n)); err != nil {
		return nil, err
	}
	if buf.Len() == 0 {
		// Present but empty stays non-nil.
		return []byte{}, nil
	}
	return buf.Bytes(), nil
}

func (r *snapshotReader) str() (string, error) {
	bytes, err := r.readBytes()
	if err != nil {
		return "", err
	}
	if !utf8.Valid(bytes) {
		return "", errors.New("head snapshot string is not UTF-8")
	}
	return string(bytes), nil
}

func (r *snapshotReader) labels() (labels.Labels, error) {
	if r.version < 8 {
		return r.labelStrings()
	}
	unnamed, err := r.uvarint(10_000)
	if err != nil {
		return "", err
	}
	for range unnamed {
		// Ids are dense in the writer's table, which a process grows to a few thousand names.
		id, err := r.uvarint(1 << 24)
		if err != nil {
			return "", err
		}
		name, err := r.str()
		if err != nil {
			return "", err
		}
		if int(id) >= len(r.names) {
			r.names = append(r.names, make([]string, int(id)+1-len(r.names))...)
		}
		r.names[id] = name
	}
	size, err := r.uvarint(64 * 1024 * 1024)
	if err != nil {
		return "", err
	}
	stored := make([]byte, size)
	if _, err := io.ReadFull(r, stored); err != nil {
		return "", err
	}
	var pairs [][2]string
	for rest := stored; len(rest) > 0; {
		id, n := binary.Uvarint(rest)
		if n <= 0 || id >= uint64(len(r.names)) || r.names[id] == "" {
			return "", errors.New("head snapshot labels have an unknown name")
		}
		rest = rest[n:]
		length, n := binary.Uvarint(rest)
		if n <= 0 || length > uint64(len(rest)-n) {
			return "", errors.New("head snapshot labels are truncated")
		}
		value := rest[n : n+int(length)]
		if !utf8.Valid(value) {
			return "", errors.New("head snapshot string is not UTF-8")
		}
		pairs = append(pairs, [2]string{r.names[id], string(value)})
		rest = rest[n+int(length):]
	}
	return labels.FromSorted(pairs), nil
}

func (r *snapshotReader) labelStrings() (labels.Labels, error) {
	count, err := r.count(10_000)
	if err != nil {
		return "", err
	}
	pairs := make([][2]string, count)
	for index := range pairs {
		if pairs[index][0], err = r.str(); err != nil {
			return "", err
		}
		if pairs[index][1], err = r.str(); err != nil {
			return "", err
		}
	}
	return labels.FromSorted(pairs), nil
}

// Keep checkpoints while their referenced files remain available so a crash can replay from them again.
func restore(chunkDir, tenantID string, keepCheckpoint bool) (*Restored, error) {
	path := filepath.Join(chunkDir, snapshotFileName)
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	restored, readErr := readSnapshot(file, chunkDir, tenantID)
	// A snapshot taken on shutdown is only valid once: the chunk files change as soon as ingestion resumes.
	if readErr != nil || restored.Checkpoint == nil || !keepCheckpoint {
		if err := os.Remove(path); err != nil {
			if restored != nil {
				_ = restored.Store.Close()
			}
			return nil, fmt.Errorf("remove head snapshot %s: %w", path, err)
		}
		if err := syncDirectory(chunkDir); err != nil {
			if restored != nil {
				_ = restored.Store.Close()
			}
			return nil, err
		}
	}
	if readErr != nil {
		fmt.Fprintf(os.Stderr, "phase=head_snapshot_invalid error=%v\n", readErr)
		return nil, nil
	}
	return restored, nil
}

type shardImage struct {
	files        []chunks.FileState
	nextSequence uint32
	tenants      map[string]*tenant
	legacy       []legacyExemplar
	nextColdID   uint64
	coldIDs      []uint64
}

type legacyExemplar struct {
	tenant   string
	seriesID uint64
	labels   labels.Labels
	exemplar mimirpb.Exemplar
}

func readSnapshot(file *os.File, chunkDir, tenantID string) (restored *Restored, err error) {
	// A corrupt snapshot can hold impossible values; it is rejected like a bad checksum.
	defer func() {
		if recovered := recover(); recovered != nil {
			restored, err = nil, fmt.Errorf("corrupt head snapshot: %v", recovered)
		}
	}()
	r := &snapshotReader{r: bufio.NewReaderSize(file, 1<<20), hasher: crc32.NewIEEE()}
	var magic [8]byte
	if _, err := io.ReadFull(r.r, magic[:]); err != nil {
		return nil, err
	}
	var version int
	switch string(magic[:]) {
	case string(snapshotMagic):
		version = 8
	case string(snapshotV7Magic):
		version = 7
	case string(snapshotV6Magic):
		version = 6
	case string(snapshotV5Magic):
		version = 5
	case string(snapshotV4Magic):
		version = 4
	case string(snapshotV3Magic):
		version = 3
	case string(snapshotLegacyMagic):
		version = 2
	default:
		return nil, errors.New("head snapshot has invalid magic")
	}
	r.version = version
	legacy := version == 2
	offsetCount, err := r.count(1_000)
	if err != nil {
		return nil, err
	}
	offsets := make([]SnapshotOffset, offsetCount)
	for index := range offsets {
		offset, err := r.i64()
		if err != nil {
			return nil, err
		}
		timestamp, err := r.i64()
		if err != nil {
			return nil, err
		}
		offsets[index] = SnapshotOffset{Offset: offset, HasOffset: offset != math.MinInt64, TimestampMs: timestamp}
		if !offsets[index].HasOffset {
			offsets[index].Offset = 0
		}
	}
	var checkpoint, engineState []byte
	if version >= 7 {
		if checkpoint, err = r.optionalBytes(); err != nil {
			return nil, err
		}
		if engineState, err = r.optionalBytes(); err != nil {
			return nil, err
		}
	}
	shardCount, err := r.count(4096)
	if err != nil {
		return nil, err
	}
	images := make([]shardImage, shardCount)
	for index := range images {
		image, err := readShard(r, version)
		if err != nil {
			return nil, err
		}
		// The shard's cold blocks: the next id, then the ids of the blocks to keep.
		if version >= 6 {
			if image.nextColdID, err = r.u64(); err != nil {
				return nil, err
			}
			count, err := r.count(1_000_000)
			if err != nil {
				return nil, err
			}
			image.coldIDs = make([]uint64, count)
			for id := range image.coldIDs {
				if image.coldIDs[id], err = r.u64(); err != nil {
					return nil, err
				}
			}
		}
		images[index] = image
	}
	var restoredExemplars map[string]*exemplars.TenantExemplars[labels.Labels]
	if !legacy {
		if restoredExemplars, err = readExemplars(r); err != nil {
			return nil, err
		}
	}
	expected := r.hasher.Sum32()
	var checksum [4]byte
	if _, err := io.ReadFull(r.r, checksum[:]); err != nil {
		return nil, err
	}
	if binary.LittleEndian.Uint32(checksum[:]) != expected {
		return nil, errors.New("head snapshot checksum mismatch")
	}
	if _, err := r.r.ReadByte(); err == nil {
		return nil, errors.New("trailing bytes in head snapshot")
	}
	if legacy {
		restoredExemplars = upgradeLegacy(images)
	}
	for _, image := range images {
		for id := range image.tenants {
			if id != tenantID {
				return nil, fmt.Errorf("snapshot tenant %q does not match %q", id, tenantID)
			}
		}
	}
	for id := range restoredExemplars {
		if id != tenantID {
			return nil, fmt.Errorf("snapshot exemplar tenant %q does not match %q", id, tenantID)
		}
	}
	shards := make([]*shardState, len(images))
	for index, image := range images {
		disk, err := chunks.ReopenDiskMapper(shardDir(chunkDir, index), image.files, image.nextSequence)
		if err != nil {
			return nil, err
		}
		cold, err := reopenCold(coldDir(chunkDir, index), image.nextColdID, image.coldIDs)
		if err != nil {
			return nil, err
		}
		shards[index] = &shardState{disk: disk, cold: cold}
		shards[index].tenant.Store(image.tenants[tenantID])
	}
	store := fromShards(tenantID, shards)
	store.exemplars = restoredExemplars[tenantID]
	return &Restored{Store: store, Offsets: offsets, Checkpoint: checkpoint, EngineState: engineState}, nil
}

// reopenCold opens the cold blocks a snapshot lists and removes anything else, like the chunk
// files.
func reopenCold(directory string, nextID uint64, ids []uint64) (*coldState, error) {
	cold, err := newColdState(directory)
	if err != nil {
		return nil, err
	}
	cold.nextID = nextID
	kept := map[string]bool{}
	for _, id := range ids {
		kept[coldBlockPath(directory, id)] = true
	}
	entries, err := os.ReadDir(directory)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		path := filepath.Join(directory, entry.Name())
		if !kept[path] {
			if err := os.Remove(path); err != nil {
				return nil, fmt.Errorf("remove stale cold block %s: %w", path, err)
			}
		}
	}
	for _, id := range ids {
		block, err := openColdBlock(coldBlockPath(directory, id), id, true)
		if err != nil {
			return nil, err
		}
		cold.blocks = append(cold.blocks, block)
		cold.changed()
		layoutChanges.Add(1)
	}
	return cold, nil
}

func readExemplars(r *snapshotReader) (map[string]*exemplars.TenantExemplars[labels.Labels], error) {
	tenants, err := r.count(1_000_000)
	if err != nil {
		return nil, err
	}
	all := make(map[string]*exemplars.TenantExemplars[labels.Labels], tenants)
	for range tenants {
		tenantID, err := r.str()
		if err != nil {
			return nil, err
		}
		capacity, err := r.u64()
		if err != nil {
			return nil, err
		}
		storage := exemplars.New[labels.Labels](int(capacity))
		labelsBySeries := map[uint64]labels.Labels{}
		count, err := r.count(100_000_000)
		if err != nil {
			return nil, err
		}
		for range count {
			seriesID, err := r.u64()
			if err != nil {
				return nil, err
			}
			stored, err := r.labels()
			if err != nil {
				return nil, err
			}
			if existing, ok := labelsBySeries[seriesID]; ok {
				stored = existing
			} else {
				labelsBySeries[seriesID] = stored
			}
			encoded, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			var exemplar mimirpb.Exemplar
			if err := exemplar.Unmarshal(encoded); err != nil {
				return nil, err
			}
			// Stored exemplars were valid when added; a window this wide re-adds them all.
			storage.Add(seriesID, func() labels.Labels { return stored }, toExemplar(&exemplar), math.MaxInt64)
		}
		all[tenantID] = storage
	}
	return all, nil
}

// upgradeLegacy derives what legacy snapshots lack: each tenant's head max time from its series,
// and tenant exemplar storage from the per-series exemplars in timestamp order.
func upgradeLegacy(images []shardImage) map[string]*exemplars.TenantExemplars[labels.Labels] {
	maxTimes := map[string]int64{}
	var all []legacyExemplar
	for index := range images {
		for tenantID, t := range images[index].tenants {
			newest := int64(math.MinInt64)
			t.series.forEach(func(entry *seriesEntry) {
				if last, ok := entry.series.maxTime(); ok {
					newest = max(newest, last)
				}
			})
			if current, ok := maxTimes[tenantID]; !ok || newest > current {
				maxTimes[tenantID] = newest
			}
		}
		all = append(all, images[index].legacy...)
	}
	if len(images) > 0 {
		for tenantID, maxTime := range maxTimes {
			home := images[0].tenants[tenantID]
			if home == nil {
				home = newTenant()
				images[0].tenants[tenantID] = home
			}
			home.maxTime = maxTime
		}
	}
	slices.SortStableFunc(all, func(a, b legacyExemplar) int {
		switch {
		case a.exemplar.TimestampMs < b.exemplar.TimestampMs:
			return -1
		case a.exemplar.TimestampMs > b.exemplar.TimestampMs:
			return 1
		}
		return 0
	})
	storage := map[string]*exemplars.TenantExemplars[labels.Labels]{}
	for _, e := range all {
		tenantStorage, ok := storage[e.tenant]
		if !ok {
			// Sized to fit; the first ingest resizes to the tenant's limit.
			tenantStorage = exemplars.New[labels.Labels](math.MaxInt)
			storage[e.tenant] = tenantStorage
		}
		tenantStorage.Add(e.seriesID, func() labels.Labels { return e.labels }, toExemplar(&e.exemplar), math.MaxInt64)
	}
	return storage
}

// inferPreV4Flags recovers what older snapshots did not record: which chunks hold out-of-order
// samples, since a chunk that starts at or before the in-order data written before it, or ends in
// an open chunk's range, can only be one, as in-order chunks are only cut before the open ones.
// The native histogram flag follows the newest open chunk.
func inferPreV4Flags(series *Series) {
	openMin := int64(math.MaxInt64)
	if series.floatHead != nil {
		openMin = series.floatHead.minTime
	}
	if series.histogram() != nil {
		openMin = min(openMin, series.histogram().FirstTimestamp())
	}
	inOrderMax := int64(math.MinInt64)
	metas := series.chunks.toSlice()
	for index := range metas {
		chunk := &metas[index]
		chunk.OutOfOrder = chunk.MinTime <= inOrderMax || chunk.MaxTime >= openMin
		if !chunk.OutOfOrder {
			inOrderMax = chunk.MaxTime
		}
	}
	series.setChunks(metas)
	var (
		float    int64
		hasFloat bool
	)
	if series.floatHead != nil {
		float, hasFloat = series.floatHead.lastTimestamp(), true
	}
	series.nativeHistogram = series.histogram() != nil && (!hasFloat || series.histogram().Last().Timestamp > float)
}

func readShard(r *snapshotReader, version int) (shardImage, error) {
	var image shardImage
	// Since version 7, the files come after the series that reference them.
	if version < 7 {
		if err := readShardFiles(r, &image); err != nil {
			return image, err
		}
	}
	image.tenants = map[string]*tenant{}
	tenantCount, err := r.count(1_000_000)
	if err != nil {
		return image, err
	}
	for range tenantCount {
		tenantID, err := r.str()
		if err != nil {
			return image, err
		}
		t := newTenant()
		if version < 7 {
			if err := readTenantState(r, version, t); err != nil {
				return image, err
			}
			seriesCount, err := r.count(100_000_000)
			if err != nil {
				return image, err
			}
			for range seriesCount {
				if err := readSeries(r, version, tenantID, t, &image); err != nil {
					return image, err
				}
			}
		} else {
			for {
				more, err := r.u8()
				if err != nil {
					return image, err
				}
				if more == 0 {
					break
				}
				if err := readSeries(r, version, tenantID, t, &image); err != nil {
					return image, err
				}
			}
			if err := readTenantState(r, version, t); err != nil {
				return image, err
			}
		}
		if _, exists := image.tenants[tenantID]; exists {
			return image, errors.New("duplicate tenant in head snapshot")
		}
		image.tenants[tenantID] = t
	}
	if version >= 7 {
		if err := readShardFiles(r, &image); err != nil {
			return image, err
		}
	}
	return image, nil
}

// readShardFiles reads a shard's chunk files.
func readShardFiles(r *snapshotReader, image *shardImage) error {
	var err error
	if image.nextSequence, err = r.u32(); err != nil {
		return err
	}
	fileCount, err := r.count(1_000_000)
	if err != nil {
		return err
	}
	image.files = make([]chunks.FileState, fileCount)
	for index := range image.files {
		file := &image.files[index]
		if file.Sequence, err = r.u32(); err != nil {
			return err
		}
		if file.Written, err = r.u64(); err != nil {
			return err
		}
		if file.MaxTime, err = r.i64(); err != nil {
			return err
		}
	}
	return nil
}

// readTenantState reads a tenant's times and metadata.
func readTenantState(r *snapshotReader, version int, t *tenant) error {
	legacy := version == 2
	var err error
	if !legacy {
		if t.maxTime, err = r.i64(); err != nil {
			return err
		}
	}
	if version >= 5 {
		if t.headMin, err = r.i64(); err != nil {
			return err
		}
		if t.truncatedTo, err = r.i64(); err != nil {
			return err
		}
	}
	if version >= 6 {
		if t.minTime, err = r.i64(); err != nil {
			return err
		}
	}
	metadataCount, err := r.count(10_000_000)
	if err != nil {
		return err
	}
	for range metadataCount {
		encoded, err := r.readBytes()
		if err != nil {
			return err
		}
		var metadata mimirpb.MetricMetadata
		if err := metadata.Unmarshal(encoded); err != nil {
			return err
		}
		seen := nowMs()
		if !legacy {
			if seen, err = r.i64(); err != nil {
				return err
			}
		}
		set, ok := t.metadata[metadata.MetricFamilyName]
		if !ok {
			set = map[metadataKey]metadataEntry{}
			t.metadata[metadata.MetricFamilyName] = set
		}
		set[metadataKey{int32(metadata.Type), metadata.Help, metadata.Unit}] = metadataEntry{metadata, seen}
	}
	return nil
}

// readSeries reads one of the tenant's series into it.
func readSeries(r *snapshotReader, version int, tenantID string, t *tenant, image *shardImage) error {
	legacy := version == 2
	stored, err := r.labels()
	if err != nil {
		return err
	}
	series := Series{}
	if series.lastIngestedMs, err = r.i64(); err != nil {
		return err
	}
	if series.lastBucketCount, err = r.u32(); err != nil {
		return err
	}
	if version >= 4 {
		flag, err := r.u8()
		if err != nil {
			return err
		}
		series.nativeHistogram = flag == 1
	}
	if version >= 5 {
		flag, err := r.u8()
		if err != nil {
			return err
		}
		series.headEvicted = flag == 1
		if series.nonOwnedSinceS, err = r.u32(); err != nil {
			return err
		}
	}
	chunkCount, err := r.count(1_000_000)
	if err != nil {
		return err
	}
	metas := make([]ChunkMeta, chunkCount)
	for index := range metas {
		meta := &metas[index]
		if meta.Ref, err = r.u64(); err != nil {
			return err
		}
		if meta.MinTime, err = r.i64(); err != nil {
			return err
		}
		if meta.MaxTime, err = r.i64(); err != nil {
			return err
		}
		if meta.Len, err = r.u32(); err != nil {
			return err
		}
		if meta.Encoding, err = r.u8(); err != nil {
			return err
		}
		if version >= 4 {
			flag, err := r.u8()
			if err != nil {
				return err
			}
			meta.OutOfOrder = flag == 1
		}
	}
	series.setChunks(metas)
	hasFloat, err := r.u8()
	if err != nil {
		return err
	}
	if hasFloat == 1 {
		fh := &floatHead{}
		if fh.minTime, err = r.i64(); err != nil {
			return err
		}
		if fh.nextAt, err = r.i64(); err != nil {
			return err
		}
		if fh.appender, err = chunks.ReadXORAppenderState(r); err != nil {
			return err
		}
		series.floatHead = fh
	}
	histogramCount, err := r.count(1_000_000)
	if err != nil {
		return err
	}
	if histogramCount > 0 {
		samples := make([]mimirpb.Histogram, histogramCount)
		for index := range samples {
			encoded, err := r.readBytes()
			if err != nil {
				return err
			}
			if err := samples[index].Unmarshal(encoded); err != nil {
				return err
			}
		}
		head, err := chunks.NewHistogramAppenderFromSamples(samples)
		if err != nil {
			return err
		}
		series.setHistogram(head)
	}
	nextAt, err := r.i64()
	if err != nil {
		return err
	}
	series.setHistogramNextAt(nextAt)
	oooCount, err := r.count(1_000_000)
	if err != nil {
		return err
	}
	if oooCount > 0 {
		series.setOutOfOrder(make([]oooSample, oooCount))
	}
	for index := range series.ooo() {
		sample := &series.ooo()[index]
		if sample.T, err = r.i64(); err != nil {
			return err
		}
		kind := uint8(0)
		if version >= 4 {
			if kind, err = r.u8(); err != nil {
				return err
			}
		}
		if kind == 0 {
			bits, err := r.u64()
			if err != nil {
				return err
			}
			sample.F = math.Float64frombits(bits)
			continue
		}
		encoded, err := r.readBytes()
		if err != nil {
			return err
		}
		h := &mimirpb.Histogram{}
		if err := h.Unmarshal(encoded); err != nil {
			return err
		}
		sample.H = h
	}
	// Counted once the samples are read.
	series.setOutOfOrder(series.ooo())
	if version < 4 {
		inferPreV4Flags(&series)
	}
	series.ownedHash = ShardByAllLabels(tenantID, stored)
	series.shardHash = labels.StableHash(stored)
	seriesHash := stored.Hash()
	if legacy {
		exemplarCount, err := r.count(10_000_000)
		if err != nil {
			return err
		}
		for range exemplarCount {
			encoded, err := r.readBytes()
			if err != nil {
				return err
			}
			var exemplar mimirpb.Exemplar
			if err := exemplar.Unmarshal(encoded); err != nil {
				return err
			}
			image.legacy = append(image.legacy, legacyExemplar{tenantID, seriesHash, stored, exemplar})
		}
	}
	if !t.series.insert(seriesHash, stored, series) {
		return errors.New("duplicate series in head snapshot")
	}
	return nil
}
