// SPDX-License-Identifier: AGPL-3.0-only

//go:build !nopools

package mimirpb

import (
	"testing"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTimeseriesFromPool(t *testing.T) {
	t.Run("new instance is provided when not available to reuse", func(t *testing.T) {
		first := TimeseriesFromPool()
		second := TimeseriesFromPool()

		assert.NotSame(t, first, second)
	})

	t.Run("instance is cleaned before reusing", func(t *testing.T) {
		ts := TimeseriesFromPool()
		ts.Labels = []LabelAdapter{{Name: "foo", Value: "bar"}}
		ts.Samples = []Sample{{Value: 1, TimestampMs: 2}}
		ReuseTimeseries(ts)

		reused := TimeseriesFromPool()
		assert.Len(t, reused.Labels, 0)
		assert.Len(t, reused.Samples, 0)
	})

	// Test that TimeseriesFromPool panics when it receives a dirty object from the pool.
	dirtyPoolTests := []struct {
		name    string
		dirtyTS *TimeSeries
	}{
		{"labels", &TimeSeries{Labels: []LabelAdapter{{Name: "foo", Value: "bar"}}}},
		{"samples", &TimeSeries{Samples: []Sample{{Value: 1, TimestampMs: 2}}}},
		{"histograms", &TimeSeries{Histograms: []Histogram{{Sum: 1.0}}}},
		{"exemplars", &TimeSeries{Exemplars: []Exemplar{{Value: 1, TimestampMs: 2}}}},
		{"CreatedTimestamp", &TimeSeries{CreatedTimestamp: 1234567890}},
		{"SkipUnmarshalingExemplars", &TimeSeries{SkipUnmarshalingExemplars: true}},
	}
	for _, tc := range dirtyPoolTests {
		t.Run("panics if pool returns dirty TimeSeries with "+tc.name, func(t *testing.T) {
			t.Cleanup(func() {
				// Drain the pool to ensure isolation. sync.Pool.Get() never returns nil
				// (it calls New if empty), so we just drain a fixed count.
				for range 1000 {
					timeSeriesPool.Get()
				}
			})
			// Flood the pool with dirty objects because sync.Pool doesn't guarantee returning
			// the same object that was just put in.
			for range 100 {
				timeSeriesPool.Put(tc.dirtyTS)
			}

			assert.Panics(t, func() {
				TimeseriesFromPool()
			})
		})
	}
}

func TestResetPreallocTimeseriesSlice(t *testing.T) {
	backing := []PreallocTimeseries{
		{TimeSeries: &TimeSeries{}, marshalledData: []byte("a")},
		{TimeSeries: &TimeSeries{}, marshalledData: []byte("b")},
		{TimeSeries: &TimeSeries{}, marshalledData: []byte("c")},
	}

	got := resetPreallocTimeseriesSlice(backing[:1])

	require.Empty(t, got)
	require.Equal(t, cap(backing), cap(got))
	require.Equal(t, make([]PreallocTimeseries, len(backing)), backing)
}

func TestReuseTimeseries_ClearsLabelsUpToCapacity(t *testing.T) {
	labels := []LabelAdapter{
		{Name: "__name__", Value: "up"},
		{Name: "job", Value: "test"},
		{Name: "replica", Value: "r1"},
	}
	// Shrink the length without clearing the tail, as an in-place removal that doesn't zero the vacated slots would.
	ts := &TimeSeries{Labels: labels[:1]}

	ReuseTimeseries(ts)

	// Every slot of the backing array must be cleared, including those past the length: they may still hold
	// strings that point into a large request buffer, which the pooled series would otherwise keep alive.
	require.Equal(t, make([]LabelAdapter, len(labels)), labels)
}

func TestReusePreallocTimeseries_DoesNotRetainUnmarshalBuffer(t *testing.T) {
	src := &TimeSeries{
		Labels: []LabelAdapter{
			{Name: "__name__", Value: "up"},
			{Name: "cluster", Value: "a"},
			{Name: "job", Value: "test"},
			{Name: "replica", Value: "r1"},
		},
		Samples: []Sample{{Value: 1, TimestampMs: 1}},
	}

	for _, tc := range []struct {
		name   string
		modify func(p *PreallocTimeseries)
	}{
		{"RemoveLabel of the last label", func(p *PreallocTimeseries) { p.RemoveLabel("replica") }},
		{"RemoveLabel of a middle label", func(p *PreallocTimeseries) { p.RemoveLabel("cluster") }},
		{"RemoveEmptyLabelValues", func(p *PreallocTimeseries) {
			p.Labels[1].Value = ""
			p.RemoveEmptyLabelValues()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf, err := src.Marshal()
			require.NoError(t, err)

			var p PreallocTimeseries
			require.NoError(t, p.Unmarshal(buf, nil, nil, false))
			ts := p.TimeSeries
			tc.modify(&p)
			ReusePreallocTimeseries(&p)

			// The unmarshalled label strings point into buf. Once the series is back in the pool, no slot of its
			// labels backing array may still reference buf, or the pooled series keeps the whole request buffer alive.
			for i, l := range ts.Labels[:cap(ts.Labels)] {
				assert.Falsef(t, pointsInto(l.Name, buf), "label %d name still references the unmarshal buffer", i)
				assert.Falsef(t, pointsInto(l.Value, buf), "label %d value still references the unmarshal buffer", i)
			}
		})
	}
}

// pointsInto returns whether the bytes of s are located inside buf.
func pointsInto(s string, buf []byte) bool {
	if len(s) == 0 || len(buf) == 0 {
		return false
	}
	start := uintptr(unsafe.Pointer(unsafe.StringData(s)))
	bufStart := uintptr(unsafe.Pointer(unsafe.SliceData(buf)))
	return start >= bufStart && start < bufStart+uintptr(len(buf))
}
