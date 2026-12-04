// SPDX-License-Identifier: AGPL-3.0-only

package mimirpb

import (
	"fmt"
	"runtime/debug"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/mem"
)

func TestInstrumentRefLeaks(t *testing.T) {
	if !refLeaksInstrumentationSupported {
		t.Skip(errRefLeaksNotAvailable)
	}

	src := WriteRequest{Timeseries: []PreallocTimeseries{{TimeSeries: &TimeSeries{
		Labels:  []UnsafeMutableLabel{{Name: "labelName", Value: "labelValue"}},
		Samples: []Sample{{TimestampMs: 1234, Value: 1337}},
	}}}}
	buf, err := src.Marshal()
	require.NoError(t, err)

	t.Run("a reference to a freed buffer faults", func(t *testing.T) {
		prev := debug.SetPanicOnFault(true)
		defer debug.SetPanicOnFault(prev)

		// With a reuse period, freed pages stay mapped but inaccessible. Without one they're unmapped
		// right away, and any other mapping, from any goroutine, can reuse them before the read below.
		cfg := InstrumentRefLeaksConfig{Percentage: 100, BeforeReusePeriod: time.Hour}
		cfg.maybeStartFreeingInstrumentedBuffers()
		codec := CustomCodecConfig{InstrumentRefLeaksConfig: cfg}.codec(prometheus.NewRegistry())

		var leakingLabelName UnsafeMutableString

		var req WriteRequest
		require.NoError(t, codec.Unmarshal(mem.BufferSlice{mem.SliceBuffer(buf)}, &req))

		// Label names are UnsafeMutableStrings pointing to buf. They shouldn't outlive
		// the call to req.FreeBuffer.
		leakingLabelName = req.Timeseries[0].Labels[0].Name

		req.FreeBuffer() // leakingLabelName becomes a leak here

		var recovered any
		func() {
			defer func() {
				recovered = recover()
			}()
			t.Log(leakingLabelName) // Just forcing a read on leakingLabelName here
		}()
		require.Equal(t, fmt.Sprint(recovered), "runtime error: invalid memory address or nil pointer dereference")
	})

	t.Run("instrumented buffers are measured", func(t *testing.T) {
		codec := CustomCodecConfig{InstrumentRefLeaksConfig: InstrumentRefLeaksConfig{Percentage: 100}}.codec(prometheus.NewRegistry())

		var req WriteRequest
		require.NoError(t, codec.Unmarshal(mem.BufferSlice{mem.SliceBuffer(buf)}, &req))

		require.Equal(t, 1.0, testutil.ToFloat64(codec.instrumentedBuffersTotalMetric))
		require.NotZero(t, testutil.ToFloat64(codec.inflightInstrumentedBytesMetric))

		req.FreeBuffer()

		require.Equal(t, 1.0, testutil.ToFloat64(codec.instrumentedBuffersTotalMetric))
		require.Zero(t, testutil.ToFloat64(codec.inflightInstrumentedBytesMetric))

		var req2 WriteRequest
		require.NoError(t, codec.Unmarshal(mem.BufferSlice{mem.SliceBuffer(buf)}, &req2))

		require.Equal(t, 2.0, testutil.ToFloat64(codec.instrumentedBuffersTotalMetric))
		require.NotZero(t, testutil.ToFloat64(codec.inflightInstrumentedBytesMetric))

		req2.FreeBuffer()

		require.Equal(t, 2.0, testutil.ToFloat64(codec.instrumentedBuffersTotalMetric))
		require.Zero(t, testutil.ToFloat64(codec.inflightInstrumentedBytesMetric))
	})
}
