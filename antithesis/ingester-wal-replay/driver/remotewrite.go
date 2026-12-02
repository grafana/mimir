// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"net/http"

	"github.com/golang/snappy"
)

// A minimal encoder for Mimir's remote write 1.0 WriteRequest (pkg/mimirpb/mimir.proto), which
// is wire compatible with Prometheus' prompb.WriteRequest plus the Source field.

const (
	sourceAPI  = 0
	sourceRule = 1
	sourceOTLP = 2
)

var sourceNames = map[int]string{sourceAPI: "api", sourceRule: "rule", sourceOTLP: "otlp"}

type label struct{ name, value string }

type sample struct {
	value float64
	ts    int64
}

type exemplar struct {
	labels []label
	value  float64
	ts     int64
}

type bucketSpan struct {
	offset int32
	length uint32
}

type histogram struct {
	isFloat        bool
	countInt       uint64
	countFloat     float64
	sum            float64
	schema         int32
	zeroThreshold  float64
	zeroCountInt   uint64
	zeroCountFloat float64
	positiveSpans  []bucketSpan
	positiveDeltas []int64   // Integer histograms.
	positiveCounts []float64 // Float histograms.
	customValues   []float64
	ts             int64
}

type timeSeries struct {
	labels     []label
	samples    []sample
	exemplars  []exemplar
	histograms []histogram
}

type metricMetadata struct {
	metricType int // 1 counter, 2 gauge, 3 histogram, ...
	family     string
	help       string
	unit       string
}

type writeRequest struct {
	series   []timeSeries
	source   int
	metadata []metricMetadata
}

func appendTag(b []byte, field int, wireType int) []byte {
	return binary.AppendUvarint(b, uint64(field)<<3|uint64(wireType))
}

func appendVarintField(b []byte, field int, v uint64) []byte {
	return binary.AppendUvarint(appendTag(b, field, 0), v)
}

func appendDoubleField(b []byte, field int, v float64) []byte {
	return binary.LittleEndian.AppendUint64(appendTag(b, field, 1), math.Float64bits(v))
}

func appendBytesField(b []byte, field int, v []byte) []byte {
	b = binary.AppendUvarint(appendTag(b, field, 2), uint64(len(v)))
	return append(b, v...)
}

func zigzag32(v int32) uint64 { return uint64(uint32((v << 1) ^ (v >> 31))) }
func zigzag64(v int64) uint64 { return uint64((v << 1) ^ (v >> 63)) }

func encodeLabel(l label) []byte {
	var b []byte
	b = appendBytesField(b, 1, []byte(l.name))
	return appendBytesField(b, 2, []byte(l.value))
}

func encodeSpan(s bucketSpan) []byte {
	var b []byte
	b = appendVarintField(b, 1, zigzag32(s.offset))
	return appendVarintField(b, 2, uint64(s.length))
}

func encodeHistogram(h histogram) []byte {
	var b []byte
	if h.isFloat {
		b = appendDoubleField(b, 2, h.countFloat)
	} else {
		b = appendVarintField(b, 1, h.countInt)
	}
	b = appendDoubleField(b, 3, h.sum)
	b = appendVarintField(b, 4, zigzag32(h.schema))
	b = appendDoubleField(b, 5, h.zeroThreshold)
	if h.isFloat {
		b = appendDoubleField(b, 7, h.zeroCountFloat)
	} else {
		b = appendVarintField(b, 6, h.zeroCountInt)
	}
	for _, s := range h.positiveSpans {
		b = appendBytesField(b, 11, encodeSpan(s))
	}
	if len(h.positiveDeltas) > 0 {
		var packed []byte
		for _, d := range h.positiveDeltas {
			packed = binary.AppendUvarint(packed, zigzag64(d))
		}
		b = appendBytesField(b, 12, packed)
	}
	if len(h.positiveCounts) > 0 {
		var packed []byte
		for _, c := range h.positiveCounts {
			packed = binary.LittleEndian.AppendUint64(packed, math.Float64bits(c))
		}
		b = appendBytesField(b, 13, packed)
	}
	b = appendVarintField(b, 15, uint64(h.ts))
	if len(h.customValues) > 0 {
		var packed []byte
		for _, v := range h.customValues {
			packed = binary.LittleEndian.AppendUint64(packed, math.Float64bits(v))
		}
		b = appendBytesField(b, 16, packed)
	}
	return b
}

func encodeTimeSeries(ts timeSeries) []byte {
	var b []byte
	for _, l := range ts.labels {
		b = appendBytesField(b, 1, encodeLabel(l))
	}
	for _, s := range ts.samples {
		var sb []byte
		sb = appendDoubleField(sb, 1, s.value)
		sb = appendVarintField(sb, 2, uint64(s.ts))
		b = appendBytesField(b, 2, sb)
	}
	for _, e := range ts.exemplars {
		var eb []byte
		for _, l := range e.labels {
			eb = appendBytesField(eb, 1, encodeLabel(l))
		}
		eb = appendDoubleField(eb, 2, e.value)
		eb = appendVarintField(eb, 3, uint64(e.ts))
		b = appendBytesField(b, 3, eb)
	}
	for _, h := range ts.histograms {
		b = appendBytesField(b, 4, encodeHistogram(h))
	}
	return b
}

func (r writeRequest) marshal() []byte {
	var b []byte
	for _, ts := range r.series {
		b = appendBytesField(b, 1, encodeTimeSeries(ts))
	}
	if r.source != sourceAPI {
		b = appendVarintField(b, 2, uint64(r.source))
	}
	for _, m := range r.metadata {
		var mb []byte
		mb = appendVarintField(mb, 1, uint64(m.metricType))
		mb = appendBytesField(mb, 2, []byte(m.family))
		mb = appendBytesField(mb, 4, []byte(m.help))
		mb = appendBytesField(mb, 5, []byte(m.unit))
		b = appendBytesField(b, 3, mb)
	}
	return b
}

// push sends the request to the distributor, and returns the HTTP status code, or an error if
// no response arrived.
func push(ctx context.Context, client *http.Client, url, tenant string, req writeRequest) (int, string, error) {
	body := snappy.Encode(nil, req.marshal())
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	httpReq.Header.Set("Content-Type", "application/x-protobuf")
	httpReq.Header.Set("Content-Encoding", "snappy")
	httpReq.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
	httpReq.Header.Set("X-Scope-OrgID", tenant)
	resp, err := client.Do(httpReq)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	if resp.StatusCode/100 != 2 {
		return resp.StatusCode, fmt.Sprintf("%s: %s", resp.Status, bytes.TrimSpace(msg)), nil
	}
	return resp.StatusCode, "", nil
}
