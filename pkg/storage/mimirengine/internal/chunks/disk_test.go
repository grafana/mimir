// SPDX-License-Identifier: AGPL-3.0-only

package chunks

import (
	"bytes"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// A file of out-of-order chunks stays, whatever its chunks' times, until retention no longer keeps those chunks.
func TestKeepsFilesOfRetainedOutOfOrderChunks(t *testing.T) {
	defer func(size int) { FileSize = size }(FileSize)
	FileSize = 16
	directory := filepath.Join(t.TempDir(), "chunks")
	mapper, err := OpenDiskMapper(directory)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mapper.Close() })
	inOrder, err := mapper.Write(bytes.Repeat([]byte{1}, 16), 10)
	require.NoError(t, err)
	outOfOrder, err := mapper.Write(bytes.Repeat([]byte{2}, 16), 5)
	require.NoError(t, err)
	mapper.NoteOutOfOrder(outOfOrder)
	// The current file, which is never removed.
	_, err = mapper.Write(bytes.Repeat([]byte{3}, 16), 30)
	require.NoError(t, err)

	require.NoError(t, mapper.TruncateRetained(20, outOfOrder))
	require.NoFileExists(t, filepath.Join(directory, fileName(uint32(inOrder>>32))))
	require.FileExists(t, filepath.Join(directory, fileName(uint32(outOfOrder>>32))), "its chunk is retained")
	require.NoError(t, mapper.TruncateRetained(20, outOfOrder+1))
	require.NoFileExists(t, filepath.Join(directory, fileName(uint32(outOfOrder>>32))))
}

func TestReadsWrittenChunksAndDeletesExpiredFiles(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "chunks")
	mapper, err := OpenDiskMapper(directory)
	require.NoError(t, err)
	first, err := mapper.Write([]byte("first"), 10)
	require.NoError(t, err)
	second, err := mapper.Write([]byte("second"), 20)
	require.NoError(t, err)
	require.Equal(t, []byte("first"), mapper.Read(first, 5))
	require.Equal(t, []byte("second"), mapper.Read(second, 6))

	big := bytes.Repeat([]byte{7}, FileSize-10)
	third, err := mapper.Write(big, 30)
	require.NoError(t, err)
	require.Equal(t, uint64(1), third>>32)
	require.FileExists(t, filepath.Join(directory, fileName(1)))

	require.NoError(t, mapper.TruncateRetained(25, math.MaxUint64))
	require.NoFileExists(t, filepath.Join(directory, fileName(0)))
	require.Equal(t, []byte{7, 7, 7}, mapper.Read(third, 3))
	require.NoError(t, mapper.TruncateRetained(1<<62, math.MaxUint64))
	require.NoFileExists(t, filepath.Join(directory, fileName(1)))

	require.NoError(t, mapper.Close())
	reopened, err := OpenDiskMapper(directory)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	entries, err := os.ReadDir(directory)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestTruncateRetainedReclaimsCurrentFile(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "chunks")
	mapper, err := OpenDiskMapper(directory)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, mapper.Close()) })

	expired, err := mapper.Write([]byte("expired"), 10)
	require.NoError(t, err)
	require.NoError(t, mapper.TruncateRetained(11, math.MaxUint64))
	require.NoFileExists(t, filepath.Join(directory, fileName(uint32(expired>>32))))

	fresh, err := mapper.Write([]byte("fresh"), 20)
	require.NoError(t, err)
	require.Equal(t, uint64(1)<<32, fresh)
	require.Equal(t, []byte("fresh"), mapper.Read(fresh, 5))
}

func TestReopenAfterReclaimingCurrentFile(t *testing.T) {
	oldSize := FileSize
	FileSize = 16
	t.Cleanup(func() { FileSize = oldSize })
	directory := filepath.Join(t.TempDir(), "chunks")
	mapper, err := OpenDiskMapper(directory)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, mapper.Close()) })

	retained, err := mapper.Write([]byte("retained"), 5)
	require.NoError(t, err)
	mapper.NoteOutOfOrder(retained)
	expired, err := mapper.Write([]byte("older data"), 10)
	require.NoError(t, err)
	require.Equal(t, uint64(1)<<32, expired)
	require.NoError(t, mapper.TruncateRetained(11, retained))
	require.NoFileExists(t, filepath.Join(directory, fileName(1)))
	require.NoError(t, mapper.Syncer()())
	files, next := mapper.State()
	require.NoError(t, mapper.Close())
	require.Equal(t, uint32(2), next)

	reopened, err := ReopenDiskMapper(directory, files, next)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	require.Equal(t, []byte("retained"), reopened.Read(retained, 8))
	fresh, err := reopened.Write([]byte("fresh"), 20)
	require.NoError(t, err)
	require.Equal(t, uint64(2)<<32, fresh)
}

func TestReopensTheFilesOfAHeadSnapshot(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "chunks")
	mapper, err := OpenDiskMapper(directory)
	require.NoError(t, err)
	ref, err := mapper.Write([]byte("kept"), 10)
	require.NoError(t, err)
	require.NoError(t, mapper.Syncer()())
	files, next := mapper.State()
	require.Equal(t, []FileState{{Sequence: 0, Written: 4, MaxTime: 10}}, files)
	require.NoError(t, mapper.Close())
	require.NoError(t, os.WriteFile(filepath.Join(directory, "stale"), nil, 0o644))

	reopened, err := ReopenDiskMapper(directory, files, next)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	require.Equal(t, []byte("kept"), reopened.Read(ref, 4))
	require.NoFileExists(t, filepath.Join(directory, "stale"))
	// New chunks go after what the snapshot recorded.
	next2, err := reopened.Write([]byte("more"), 20)
	require.NoError(t, err)
	require.Equal(t, uint64(4), next2)
}

func TestAnonymousChunkFiles(t *testing.T) {
	mapper, err := OpenDiskMapper("")
	require.NoError(t, err)
	t.Cleanup(func() { _ = mapper.Close() })
	ref, err := mapper.Write([]byte("anonymous"), 1)
	require.NoError(t, err)
	require.Equal(t, []byte("anonymous"), mapper.Read(ref, 9))
}

// A sync writes what was written since the last one: full files synced before are not synced again.
func TestSyncerSyncsWhatWasWrittenSince(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "chunks")
	mapper, err := OpenDiskMapper(directory)
	require.NoError(t, err)
	_, err = mapper.Write(bytes.Repeat([]byte{1}, FileSize-3), 10)
	require.NoError(t, err)
	_, err = mapper.Write([]byte("second"), 20)
	require.NoError(t, err)
	require.NoError(t, mapper.Syncer()())
	for _, file := range mapper.files {
		require.Equal(t, int64(file.written), file.synced.Load())
	}

	_, err = mapper.Write([]byte("third"), 30)
	require.NoError(t, err)
	current := mapper.current()
	require.Less(t, current.synced.Load(), int64(current.written))
	require.Equal(t, int64(FileSize-3), mapper.files[0].synced.Load(), "the full file stays synced")
	require.NoError(t, mapper.Syncer()())
	require.Equal(t, int64(current.written), current.synced.Load())

	// A restore maps files the snapshot synced before it was written.
	files, next := mapper.State()
	require.NoError(t, mapper.Close())
	reopened, err := ReopenDiskMapper(directory, files, next)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	for _, file := range reopened.files {
		require.Equal(t, int64(file.written), file.synced.Load())
	}
	require.Equal(t, []byte("third"), reopened.Read(uint64(1)<<32|6, 5))
}

func TestChunkWriteReservationFailure(t *testing.T) {
	m, err := OpenDiskMapper(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, m.Close()) })
	m.BeforeWrite = func(int) error { return os.ErrPermission }
	_, err = m.Write([]byte{1}, 10)
	require.ErrorIs(t, err, os.ErrPermission)
	files, _ := m.State()
	require.Empty(t, files)
}
