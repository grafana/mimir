// SPDX-License-Identifier: AGPL-3.0-only

package encoding

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/util/filepool"
)

func TestNewDecbufAt64(t *testing.T) {
	for _, tc := range []struct {
		name    string
		length  uint64
		corrupt bool
		want    error
	}{
		{name: "valid", length: 6},
		{name: "overflow", length: math.MaxUint64, want: ErrInvalidSize},
		{name: "truncated", length: 100, want: ErrInvalidSize},
		{name: "bad checksum", length: 6, corrupt: true, want: ErrInvalidChecksum},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := make([]byte, 3+8+6+4+3)
			binary.BigEndian.PutUint64(data[3:], tc.length)
			copy(data[11:], "abcdef")
			binary.BigEndian.PutUint32(data[17:], crc32.Checksum(data[11:17], table))
			if tc.corrupt {
				data[17] ^= 1
			}
			file := filepath.Join(t.TempDir(), "section")
			require.NoError(t, os.WriteFile(file, data, 0600))
			factory := NewFilePoolDecbufFactory(file, 0, filepool.NewFilePoolMetrics(nil))
			t.Cleanup(func() { require.NoError(t, factory.Close()) })
			d := NewDecbufAt64(t.Context(), factory, 3, table)
			defer func() { require.NoError(t, d.Close()) }()
			require.ErrorIs(t, d.Err(), tc.want)
			if tc.want != nil {
				return
			}
			require.Equal(t, 8, d.Offset())
			require.Equal(t, 10, d.Len())
			require.Equal(t, []byte("abcdef"), d.Bytes(6))
			d.ResetAt(8)
			require.Equal(t, byte('a'), d.Byte())
			d.ResetAt(18)
			require.Zero(t, d.Len())
			require.Empty(t, d.Bytes(1))
			require.ErrorIs(t, d.Err(), ErrInvalidSize)
		})
	}
}

func TestNewDecbufAt64WideSection(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("wide index sections require 64-bit offsets")
	}
	for _, tc := range []struct {
		name           string
		offset, length int64
		checksum       bool
	}{
		{name: "wide payload", offset: 3, length: 1<<32 + 64},
		{name: "wide offset", offset: 1<<32 + 128, length: 6, checksum: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filename := filepath.Join(t.TempDir(), "wide-section")
			f, err := os.Create(filename)
			require.NoError(t, err)
			require.NoError(t, f.Truncate(tc.offset+8+tc.length+4))
			var header [8]byte
			binary.BigEndian.PutUint64(header[:], uint64(tc.length))
			_, err = f.WriteAt(header[:], tc.offset)
			require.NoError(t, err)
			marker := []byte("abcdef")
			_, err = f.WriteAt(marker, tc.offset+8+tc.length-int64(len(marker)))
			require.NoError(t, err)
			if tc.checksum {
				var sum [4]byte
				binary.BigEndian.PutUint32(sum[:], crc32.Checksum(marker, table))
				_, err = f.WriteAt(sum[:], tc.offset+8+tc.length)
				require.NoError(t, err)
			}
			require.NoError(t, f.Close())
			factory := NewFilePoolDecbufFactory(filename, 0, filepool.NewFilePoolMetrics(nil))
			t.Cleanup(func() { require.NoError(t, factory.Close()) })
			var checksumTable *crc32.Table
			if tc.checksum {
				checksumTable = table
			}
			d := NewDecbufAt64(t.Context(), factory, int(tc.offset), checksumTable)
			defer func() { require.NoError(t, d.Close()) }()
			require.NoError(t, d.Err())
			require.Equal(t, int(tc.length)+4, d.Len())
			d.ResetAt(8 + int(tc.length) - len(marker))
			require.Equal(t, marker, d.Bytes(len(marker)))
			require.NoError(t, d.Err())
			require.Equal(t, 8+int(tc.length), d.Offset())
			require.Equal(t, 4, d.Len())
			d.ResetAt(8 + int(tc.length) + 4)
			require.NoError(t, d.Err())
			require.Zero(t, d.Len())
			d.ResetAt(8 + int(tc.length) + 5)
			require.ErrorIs(t, d.Err(), ErrInvalidSize)
		})
	}
}

func TestNewDecbufAt64NegativeOffset(t *testing.T) {
	d := NewDecbufAt64(t.Context(), nil, -1, nil)
	require.ErrorIs(t, d.Err(), ErrInvalidSize)
}

func TestSectionReaderNegativeOffsets(t *testing.T) {
	r := &sectionReader{size: 10}
	require.ErrorIs(t, r.ResetAt(-1), ErrInvalidSize)
	require.ErrorIs(t, r.Skip(-1), ErrInvalidSize)
	_, err := r.Peek(-1)
	require.ErrorIs(t, err, ErrInvalidSize)
}

func TestNewDecbufAt64Hashing(t *testing.T) {
	makeFile := func(t *testing.T, payload []byte, corruptCRC bool) *FilePoolDecbufFactory {
		t.Helper()
		const prefix = 5
		data := make([]byte, prefix+8+len(payload)+crc32.Size+3)
		binary.BigEndian.PutUint64(data[prefix:], uint64(len(payload)))
		copy(data[prefix+8:], payload)
		sum := crc32.Checksum(payload, table)
		if corruptCRC {
			sum ^= 1
		}
		binary.BigEndian.PutUint32(data[prefix+8+len(payload):], sum)
		file := filepath.Join(t.TempDir(), "section")
		require.NoError(t, os.WriteFile(file, data, 0600))
		factory := NewFilePoolDecbufFactory(file, 0, filepool.NewFilePoolMetrics(nil))
		t.Cleanup(func() { require.NoError(t, factory.Close()) })
		return factory
	}

	t.Run("repeated peek then skip hashes each consumed byte once", func(t *testing.T) {
		payload := []byte("0123456789abcdef")
		factory := makeFile(t, payload, false)
		d, verify := NewDecbufAt64Hashing(t.Context(), factory, 5, table)
		defer func() { require.NoError(t, d.Close()) }()
		require.NoError(t, d.Err())
		require.Equal(t, len(payload), d.Len())

		// Peek overlapping prefixes multiple times before consuming via Skip.
		b, err := d.r.Peek(10)
		require.NoError(t, err)
		require.Equal(t, []byte("0123456789"), b)
		b, err = d.r.Peek(4)
		require.NoError(t, err)
		require.Equal(t, []byte("0123"), b)
		require.NoError(t, d.r.Skip(2))

		// Second Peek + Skip advances through the next bytes.
		b, err = d.r.Peek(4)
		require.NoError(t, err)
		require.Equal(t, []byte("2345"), b)
		require.NoError(t, d.r.Skip(3))

		// Skip without preceding Peek uses the read-and-hash fallback.
		require.NoError(t, d.r.Skip(3))

		// Read via UnsafeBytes and Bytes, then confirm clamping at payloadEnd.
		require.Equal(t, []byte("89ab"), d.UnsafeBytes(4))
		require.Equal(t, []byte("cdef"), d.Bytes(4))
		require.NoError(t, d.Err())
		require.Zero(t, d.Len())

		// Cannot peek, skip, or read past payloadEnd into trailing CRC bytes.
		b, err = d.r.Peek(4)
		require.NoError(t, err)
		require.Empty(t, b)
		require.ErrorIs(t, d.r.Skip(1), ErrInvalidSize)
		_, err = d.r.Read(1)
		require.ErrorIs(t, err, ErrInvalidSize)

		require.NoError(t, verify(t.Context()))
	})

	t.Run("large read and partial drain verify CRC", func(t *testing.T) {
		payload := []byte(strings.Repeat("a", sequentialReaderBufferSize+128) + "tail-data")
		factory := makeFile(t, payload, false)
		d, verify := NewDecbufAt64Hashing(t.Context(), factory, 5, table)
		defer func() { require.NoError(t, d.Close()) }()
		require.NoError(t, d.Err())
		got := d.UnsafeBytes(sequentialReaderBufferSize + 128)
		require.NoError(t, d.Err())
		require.Equal(t, payload[:sequentialReaderBufferSize+128], got)
		require.NoError(t, verify(t.Context()))
	})

	t.Run("corrupt CRC detected on drain and empty payload", func(t *testing.T) {
		for _, payload := range [][]byte{nil, []byte("abcdef")} {
			factory := makeFile(t, payload, true)
			d, verify := NewDecbufAt64Hashing(t.Context(), factory, 5, table)
			defer func() { require.NoError(t, d.Close()) }()
			require.NoError(t, d.Err())
			require.ErrorIs(t, verify(t.Context()), ErrInvalidChecksum)
		}
	})

	t.Run("valid empty payload", func(t *testing.T) {
		factory := makeFile(t, nil, false)
		d, verify := NewDecbufAt64Hashing(t.Context(), factory, 5, table)
		defer func() { require.NoError(t, d.Close()) }()
		require.NoError(t, d.Err())
		require.Zero(t, d.Len())
		require.NoError(t, verify(t.Context()))
	})

	t.Run("nil crc32 table returns error", func(t *testing.T) {
		d, verify := NewDecbufAt64Hashing(t.Context(), nil, 0, nil)
		require.EqualError(t, d.Err(), "nil crc32 table")
		require.Nil(t, verify)
	})

	t.Run("context cancellation during verify drain", func(t *testing.T) {
		factory := makeFile(t, []byte(strings.Repeat("x", 64*1024)), false)
		d, verify := NewDecbufAt64Hashing(t.Context(), factory, 5, table)
		defer func() { require.NoError(t, d.Close()) }()
		require.NoError(t, d.Err())
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, verify(ctx), context.Canceled)
	})
}
