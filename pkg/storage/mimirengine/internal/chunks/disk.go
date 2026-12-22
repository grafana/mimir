// SPDX-License-Identifier: AGPL-3.0-only

// Package chunks holds the ingester's chunks: the memory-mapped files completed chunks live in, the
// appenders of open chunks, and the merging of overlapping in-order and out-of-order chunks.
package chunks

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync/atomic"

	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/mmap"
)

// FileSize is the size of every chunk file, which is mapped whole. Tests that need many files make it smaller.
var FileSize = 128 * 1024 * 1024

// FileState is the written length and newest chunk time of one chunk file, as a head snapshot
// records it.
type FileState struct {
	Sequence uint32
	Written  uint64
	MaxTime  int64
}

// Ref locates a completed chunk: file sequence in the high 32 bits, byte offset in the low 32 bits.
type Ref = uint64

type chunkFile struct {
	data    []byte
	written int
	// The bytes from the start a sync wrote to disk: chunks are only appended, so a sync only writes what came after.
	// Set by a Syncer without the caller's lock.
	synced  atomic.Int64
	maxTime int64
	// One past the reference of the last out-of-order chunk in the file, or 0: out-of-order chunks are kept by when
	// they were compacted, not by their samples' times.
	outOfOrderEnd Ref
}

// DiskMapper keeps completed chunks in memory-mapped files, like the Prometheus head's
// `chunks_head`, so only open chunks stay on the heap, which the garbage collector never scans.
// The files are a cache rebuilt from the segment log on startup.
type DiskMapper struct {
	// Migration can fill a mapped file faster than the device can flush it.
	BeforeWrite func(bytes int) error
	directory   string
	// By sequence, nil once removed: queries resolve a file per chunk read, and sequences only grow.
	files        []*chunkFile
	first        uint32
	nextSequence uint32
	// What runs the unmaps of the files TruncateBefore removes, when they wait for their readers.
	deferUnmap func(unmap func())
	// What removes the files TruncateBefore drops, when a head snapshot written earlier may still reference them.
	remove func(path string)
}

// OpenDiskMapper removes any previous files in directory. Without a directory, chunks use
// anonymous mappings.
func OpenDiskMapper(directory string) (*DiskMapper, error) {
	if directory != "" {
		if err := os.RemoveAll(directory); err != nil {
			return nil, fmt.Errorf("remove chunk directory %s: %w", directory, err)
		}
		if err := os.MkdirAll(directory, 0o755); err != nil {
			return nil, fmt.Errorf("create chunk directory %s: %w", directory, err)
		}
	}
	return &DiskMapper{directory: directory}, nil
}

// ReopenDiskMapper maps the files a head snapshot describes and removes anything else in directory.
func ReopenDiskMapper(directory string, files []FileState, nextSequence uint32) (*DiskMapper, error) {
	m := &DiskMapper{directory: directory, nextSequence: nextSequence}
	known := make(map[uint32]bool, len(files))
	for _, state := range files {
		path := filepath.Join(directory, fileName(state.Sequence))
		data, err := mapFile(path, false)
		if err != nil {
			_ = m.Close()
			return nil, err
		}
		if state.Written > uint64(FileSize) {
			_ = mmap.Unmap(data)
			_ = m.Close()
			return nil, fmt.Errorf("chunk file %s does not match the head snapshot", path)
		}
		file := &chunkFile{data: data, written: int(state.Written), maxTime: state.MaxTime}
		// The snapshot was written after its files were synced.
		file.synced.Store(int64(state.Written))
		m.put(state.Sequence, file)
		known[state.Sequence] = true
	}
	entries, err := os.ReadDir(directory)
	if err != nil {
		_ = m.Close()
		return nil, err
	}
	for _, entry := range entries {
		sequence, err := strconv.ParseUint(entry.Name(), 10, 32)
		if err == nil && known[uint32(sequence)] {
			continue
		}
		path := filepath.Join(directory, entry.Name())
		if err := os.RemoveAll(path); err != nil {
			_ = m.Close()
			return nil, fmt.Errorf("remove stale chunk file %s: %w", path, err)
		}
	}
	return m, nil
}

// Directory is where the files are, empty for anonymous mappings.
func (m *DiskMapper) Directory() string {
	return m.directory
}

// Relocate updates future file operations after the private staging directory is renamed.
func (m *DiskMapper) Relocate(directory string) { m.directory = directory }

// State describes the files for a head snapshot, with the next file's sequence.
func (m *DiskMapper) State() ([]FileState, uint32) {
	var files []FileState
	for index, file := range m.files {
		if file != nil {
			files = append(files, FileState{
				Sequence: m.first + uint32(index),
				Written:  uint64(file.written),
				MaxTime:  file.maxTime,
			})
		}
	}
	return files, m.nextSequence
}

// Sync writes dirty mapped pages so a head snapshot never references chunk bytes that are not on
// disk.
func (m *DiskMapper) Sync() error {
	return m.Syncer()()
}

// Syncer is Sync for the chunks written now, which can run without the caller's lock as long as no
// file is removed or unmapped meanwhile: a paced head snapshot syncs while appends go on. It syncs
// the pages written since the last sync only: syncing every mapped file whole each snapshot, even
// those full and synced long before, was most of a snapshot's system time.
func (m *DiskMapper) Syncer() func() error {
	type unsynced struct {
		file    *chunkFile
		from    int
		written int
	}
	var files []unsynced
	pageSize := os.Getpagesize()
	for _, file := range m.files {
		if file == nil {
			continue
		}
		if synced := int(file.synced.Load()); file.written > synced {
			files = append(files, unsynced{file: file, from: synced / pageSize * pageSize, written: file.written})
		}
	}
	return func() error {
		for _, unsynced := range files {
			if err := mmap.Flush(unsynced.file.data[unsynced.from:unsynced.written]); err != nil {
				return fmt.Errorf("sync chunk file: %w", err)
			}
			unsynced.file.synced.Store(int64(unsynced.written))
		}
		return nil
	}
}

// Write appends a completed chunk ending at maxTime.
func (m *DiskMapper) Write(data []byte, maxTime int64) (Ref, error) {
	if len(data) > FileSize {
		panic("chunk exceeds chunk file size")
	}
	if m.BeforeWrite != nil {
		if err := m.BeforeWrite(len(data)); err != nil {
			return 0, err
		}
	}
	current := m.current()
	if current == nil || current.written+len(data) > FileSize {
		if err := m.createFile(); err != nil {
			return 0, err
		}
		current = m.current()
	}
	offset := current.written
	copy(current.data[offset:], data)
	current.written += len(data)
	current.maxTime = max(current.maxTime, maxTime)
	sequence := m.first + uint32(len(m.files)-1)
	return uint64(sequence)<<32 | uint64(offset), nil
}

// Read returns a chunk's bytes, which stay valid until TruncateBefore removes its file.
func (m *DiskMapper) Read(ref Ref, length uint32) []byte {
	return m.files[uint32(ref>>32)-m.first].read(ref, length)
}

// FileReader resolves references selected before a truncation. The caller must hold
// the store's read guard until it is done with the returned bytes.
type FileReader struct {
	files []*chunkFile
	first uint32
}

// Reader snapshots the file index under the shard lock. Truncation can clear
// entries in the live index even while the read guard keeps their mappings valid.
func (m *DiskMapper) Reader() *FileReader {
	return &FileReader{files: slices.Clone(m.files), first: m.first}
}

func (r *FileReader) Read(ref Ref, length uint32) []byte {
	return r.files[uint32(ref>>32)-r.first].read(ref, length)
}

func (file *chunkFile) read(ref Ref, length uint32) []byte {
	offset := int(uint32(ref))
	return file.data[offset : offset+int(length) : offset+int(length)]
}

// DeferUnmaps makes the files TruncateBefore removes stay mapped until release runs what it is given: the slices Read
// returned for them stay valid for the readers that have them, which then don't copy them.
func (m *DiskMapper) DeferUnmaps(release func(unmap func())) {
	m.deferUnmap = release
}

// DeferRemovals makes TruncateBefore hand the paths of the files it drops to remove instead of removing them: the
// last head snapshot may reference them, until the next one is written.
func (m *DiskMapper) DeferRemovals(remove func(path string)) {
	m.remove = remove
}

// NoteOutOfOrder records that the chunk at ref is an out-of-order one, which TruncateRetained keeps its file for.
func (m *DiskMapper) NoteOutOfOrder(ref Ref) {
	index := int(uint32(ref>>32) - m.first)
	if index < 0 || index >= len(m.files) || m.files[index] == nil {
		return
	}
	file := m.files[index]
	file.outOfOrderEnd = max(file.outOfOrderEnd, ref+1)
}

// TruncateBefore deletes files whose chunks all end before cutoff; callers must drop references
// to them first, unless DeferUnmaps keeps them mapped for them.
func (m *DiskMapper) TruncateBefore(cutoff int64) error {
	return m.TruncateRetained(cutoff, math.MaxUint64)
}

// TruncateRetained is TruncateBefore for files without out-of-order chunks from outOfOrderFrom on, which the
// retention keeps whatever their samples' times.
func (m *DiskMapper) TruncateRetained(cutoff int64, outOfOrderFrom Ref) error {
	var errs []error
	for index, file := range m.files {
		if file == nil || file.maxTime >= cutoff || file.outOfOrderEnd > outOfOrderFrom {
			continue
		}
		m.files[index] = nil
		if m.deferUnmap != nil {
			// Removing the file is fine: the mapping keeps it until it is unmapped.
			data := file.data
			m.deferUnmap(func() { _ = mmap.Unmap(data) })
		} else {
			errs = append(errs, mmap.Unmap(file.data))
		}
		if m.directory != "" {
			path := filepath.Join(m.directory, fileName(m.first+uint32(index)))
			if m.remove != nil {
				m.remove(path)
			} else if err := os.Remove(path); err != nil {
				errs = append(errs, fmt.Errorf("remove chunk file %s: %w", path, err))
			}
		}
	}
	// Files leave from the front as they age, so the slice doesn't grow with the process lifetime.
	for len(m.files) > 0 && m.files[0] == nil {
		m.files = m.files[1:]
		m.first++
	}
	return errors.Join(errs...)
}

// Close unmaps every file, which invalidates every slice Read returned.
func (m *DiskMapper) Close() error {
	var errs []error
	for index, file := range m.files {
		if file != nil {
			errs = append(errs, mmap.Unmap(file.data))
			m.files[index] = nil
		}
	}
	return errors.Join(errs...)
}

func (m *DiskMapper) current() *chunkFile {
	// A snapshot can omit the last file after retention removed it. Keep older files closed to appends.
	if len(m.files) == 0 || m.first+uint32(len(m.files)) != m.nextSequence {
		return nil
	}
	return m.files[len(m.files)-1]
}

func (m *DiskMapper) put(sequence uint32, file *chunkFile) {
	if len(m.files) == 0 {
		m.first = sequence
	}
	for m.first+uint32(len(m.files)) <= sequence {
		m.files = append(m.files, nil)
	}
	m.files[sequence-m.first] = file
}

func (m *DiskMapper) createFile() error {
	sequence := m.nextSequence
	var data []byte
	var err error
	if m.directory != "" {
		data, err = mapFile(filepath.Join(m.directory, fileName(sequence)), true)
	} else {
		data, err = mmap.Anonymous(FileSize)
		if err != nil {
			err = fmt.Errorf("map anonymous chunk file: %w", err)
		}
	}
	if err != nil {
		return err
	}
	m.nextSequence++
	m.put(sequence, &chunkFile{data: data, maxTime: math.MinInt64})
	return nil
}

func mapFile(path string, create bool) ([]byte, error) {
	flags := os.O_RDWR
	if create {
		flags |= os.O_CREATE | os.O_EXCL
	}
	file, err := os.OpenFile(path, flags, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open chunk file %s: %w", path, err)
	}
	defer file.Close()
	if create {
		if err := file.Truncate(int64(FileSize)); err != nil {
			return nil, fmt.Errorf("size chunk file %s: %w", path, err)
		}
	} else {
		info, err := file.Stat()
		if err != nil {
			return nil, err
		}
		if info.Size() != int64(FileSize) {
			return nil, fmt.Errorf("chunk file %s does not match the head snapshot", path)
		}
	}
	// The mapping outlives the descriptor.
	data, err := mmap.Map(file, FileSize, true)
	if err != nil {
		return nil, fmt.Errorf("map chunk file %s: %w", path, err)
	}
	return data, nil
}

func fileName(sequence uint32) string {
	return fmt.Sprintf("%08d", sequence)
}
