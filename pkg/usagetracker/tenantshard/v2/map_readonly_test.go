// SPDX-License-Identifier: AGPL-3.0-only

//go:build linux || darwin

package v2

import (
	"syscall"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/grafana/mimir/pkg/usagetracker/clock"
)

func TestMapPutUnchangedDoesNotWriteData(t *testing.T) {
	m := New(64, testNumShards)
	series := atomic.NewUint64(0)
	limit := atomic.NewUint64(1000)

	const initial = clock.Minutes(42)
	for k := uint64(1); k <= 32; k++ {
		created, rejected := m.Put(k, initial, series, limit, true)
		require.True(t, created)
		require.False(t, rejected)
	}

	pageSize := syscall.Getpagesize()
	byteLen := len(m.data) * int(unsafe.Sizeof(data{}))
	allocLen := (byteLen + pageSize - 1) / pageSize * pageSize

	raw, err := syscall.Mmap(-1, 0, allocLen, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_PRIVATE|syscall.MAP_ANON)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, syscall.Munmap(raw))
	})

	mapped := unsafe.Slice((*data)(unsafe.Pointer(&raw[0])), len(m.data)) // #nosec G103 -- nosemgrep: use-of-unsafe-block
	copy(mapped, m.data)
	m.data = mapped

	// Make m.data read-only: any store to m.data while the value does not need to change faults the process.
	require.NoError(t, syscall.Mprotect(raw, syscall.PROT_READ))

	for k := uint64(1); k <= 32; k++ {
		created, rejected := m.Put(k, initial, series, limit, true)
		require.False(t, created)
		require.False(t, rejected)

		created, rejected = m.Put(k, initial, series, nil, false)
		require.False(t, created)
		require.False(t, rejected)

		created, rejected = m.Put(k, initial-1, series, nil, false)
		require.False(t, created)
		require.False(t, rejected)
	}

	require.NoError(t, syscall.Mprotect(raw, syscall.PROT_READ|syscall.PROT_WRITE))

	const updated = clock.Minutes(43)
	for k := uint64(1); k <= 32; k++ {
		created, rejected := m.Put(k, updated, series, limit, true)
		require.False(t, created)
		require.False(t, rejected)
	}
	m.Iterate(func(_ uint64, v clock.Minutes) {
		require.Equal(t, updated, v)
	})
}
