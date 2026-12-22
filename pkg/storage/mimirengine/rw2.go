// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/cespare/xxhash/v2"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/labels"
)

var errMalformedRW2 = errors.New("malformed remote write 2.0 record")

// rw2Series is a series of a record, by where its parts are in the source's buffers.
type rw2Series struct {
	refsAt, refsTo       int32
	samplesAt, samplesTo int32
	// The position of the series' metadata in the source's, or -1.
	metadata int32
	// Whether the series has more than floats, which only decoding it reads: histograms, exemplars or a created
	// timestamp.
	other bool
}

// rw2Metadata is a series' metadata.
type rw2Metadata struct {
	series     int32
	metricType mimirpb.MetricMetadata_MetricType
	help, unit string
}

// rw2Source is the series of a remote write 2.0 record, read without decoding it into a request: the labels are
// symbol references, which resolve against the common and per-record symbol tables.
type rw2Source struct {
	symbols     []string
	symbolBytes []byte
	symbolEnds  []int
	// The references below offset are to common, the ones from it to symbols.
	common   []string
	offset   uint32
	refs     []uint32
	floats   []mimirpb.Sample
	series   []rw2Series
	metadata []rw2Metadata
	bodies   [][]byte
	content  []byte
	source   mimirpb.WriteRequest_SourceEnum
	// Whether the record has fields of its own this doesn't read, which only decoding it does.
	partial bool
	// The oldest timestamp of the record's samples, histograms and exemplars.
	minTimestamp int64
	// Each symbol's label name id plus one, by reference, once looked up, or absentName: a record names its series'
	// labels with a few symbols, which are looked up once rather than for every series.
	nameIDs   []uint32
	valueTags []uint64
	// The series AppendRW2 appends the floats of.
	fast []int
}

// absentName is a symbol no label name has: no series has a label of that name.
const absentName = ^uint32(0)

var rw2Sources = sync.Pool{New: func() any { return &rw2Source{} }}

func (s *rw2Source) symbol(ref uint32) (string, bool) {
	if ref < s.offset {
		if int(ref) >= len(s.common) {
			return "", false
		}
		return s.common[ref], true
	}
	ref -= s.offset
	if int(ref) >= len(s.symbols) {
		return "", false
	}
	return s.symbols[ref], true
}

func (s *rw2Source) metricName(index int) string {
	return s.labelValue(index, metricNameLabel)
}

func (s *rw2Source) labelValue(index int, name string) string {
	series := &s.series[index]
	refs := s.refs[series.refsAt:series.refsTo]
	for at := 0; at+1 < len(refs); at += 2 {
		// References were checked when the record was read.
		if labelName, _ := s.symbol(refs[at]); labelName == name {
			value, _ := s.symbol(refs[at+1])
			return value
		}
	}
	return ""
}

func (s *rw2Source) pairs(index int, into [][2]string) ([][2]string, string) {
	series := &s.series[index]
	var name string
	refs := s.refs[series.refsAt:series.refsTo]
	for at := 0; at+1 < len(refs); at += 2 {
		// References were checked when the record was read.
		labelName, _ := s.symbol(refs[at])
		value, _ := s.symbol(refs[at+1])
		into = append(into, [2]string{labelName, value})
		if labelName == metricNameLabel {
			name = value
		}
	}
	return into, name
}

// key appends the series' labels as labels.Labels encodes them, or reports false when one of its names isn't one the
// engine has, which no series it has can then have.
func (s *rw2Source) key(index int, into []byte) ([]byte, bool) {
	series := &s.series[index]
	refs := s.refs[series.refsAt:series.refsTo]
	for at := 0; at+1 < len(refs); at += 2 {
		id := s.nameIDs[refs[at]]
		if id == 0 {
			// References were checked when the record was read.
			name, _ := s.symbol(refs[at])
			id = absentName
			if known, ok := labels.Lookup(name); ok {
				id = known + 1
			}
			s.nameIDs[refs[at]] = id
		}
		if id == absentName {
			return into, false
		}
		value, _ := s.symbol(refs[at+1])
		into = s.appendKey(into, refs[at+1], id-1, value)
	}
	return into, true
}

func (s *rw2Source) samples(index int) []mimirpb.Sample {
	series := &s.series[index]
	return s.floats[series.samplesAt:series.samplesTo]
}

// read reads the record's symbols and series.
func (s *rw2Source) read(content []byte, common []string, offset uint32) error {
	s.symbols, s.refs, s.floats, s.series, s.metadata, s.bodies = s.symbols[:0], s.refs[:0], s.floats[:0], s.series[:0], s.metadata[:0], s.bodies[:0]
	s.common, s.offset, s.content, s.source, s.partial, s.minTimestamp = common, offset, content, mimirpb.API, false, math.MaxInt64
	s.symbolBytes, s.symbolEnds = s.symbolBytes[:0], s.symbolEnds[:0]
	// Symbols can follow the series that reference them.
	rest := content
	for len(rest) > 0 {
		field, wire, body, next, ok := protoField(rest)
		if !ok {
			return errMalformedRW2
		}
		rest = next
		switch {
		case field == 4 && wire == 2:
			s.symbolBytes = append(s.symbolBytes, body...)
			s.symbolEnds = append(s.symbolEnds, len(s.symbolBytes))
		case field == 5 && wire == 2:
			s.bodies = append(s.bodies, body)
		case field == 2 && wire == 0:
			source, _ := binary.Uvarint(body)
			s.source = mimirpb.WriteRequest_SourceEnum(source)
		case field == 1:
			// Series of a version 1 request, which this doesn't read.
			return errMalformedRW2
		case field == 1000 || field == 1001:
			// Validation the distributor did.
		default:
			s.partial = true
		}
	}
	// One immutable copy lets all symbols share storage without retaining the Kafka batch.
	data := string(s.symbolBytes)
	start := 0
	for _, end := range s.symbolEnds {
		s.symbols = append(s.symbols, data[start:end])
		start = end
	}
	for _, body := range s.bodies {
		if err := s.readSeries(body); err != nil {
			return err
		}
	}
	symbols := int(s.offset) + len(s.symbols)
	s.nameIDs = slices.Grow(s.nameIDs[:0], symbols)[:symbols]
	clear(s.nameIDs)
	// Large records must not enlarge every pooled decoder's value cache.
	cachedSymbols := min(symbols, 65536)
	s.valueTags = slices.Grow(s.valueTags[:0], cachedSymbols)[:cachedSymbols]
	clear(s.valueTags)
	return nil
}

func (s *rw2Source) readSeries(body []byte) error {
	series := rw2Series{refsAt: int32(len(s.refs)), samplesAt: int32(len(s.floats)), metadata: -1}
	for len(body) > 0 {
		field, wire, value, next, ok := protoField(body)
		if !ok {
			return errMalformedRW2
		}
		body = next
		switch {
		case field == 1 && wire == 2:
			for len(value) > 0 {
				ref, size := binary.Uvarint(value)
				if size <= 0 {
					return errMalformedRW2
				}
				value = value[size:]
				if _, ok := s.symbol(uint32(ref)); !ok {
					return errMalformedRW2
				}
				s.refs = append(s.refs, uint32(ref))
			}
		case field == 2 && wire == 2:
			var sample mimirpb.Sample
			for len(value) > 0 {
				sampleField, sampleWire, sampleValue, sampleNext, ok := protoField(value)
				if !ok {
					return errMalformedRW2
				}
				value = sampleNext
				switch {
				case sampleField == 1 && sampleWire == 1:
					sample.Value = math.Float64frombits(binary.LittleEndian.Uint64(sampleValue))
				case sampleField == 2 && sampleWire == 0:
					timestamp, _ := binary.Uvarint(sampleValue)
					sample.TimestampMs = int64(timestamp)
				}
			}
			s.floats = append(s.floats, sample)
			s.minTimestamp = min(s.minTimestamp, sample.TimestampMs)
		case field == 5 && wire == 2:
			if len(value) == 0 {
				// The empty metadata writers put in every series.
				continue
			}
			metadata, err := s.readMetadata(value)
			if err != nil {
				return err
			}
			metadata.series = int32(len(s.series))
			series.metadata = int32(len(s.metadata))
			s.metadata = append(s.metadata, metadata)
		case field == 3 && wire == 2:
			// A histogram, whose timestamp is its field 15.
			series.other = true
			if err := s.observeTimestamp(value, 15); err != nil {
				return err
			}
		case field == 4 && wire == 2:
			// An exemplar, whose timestamp is its field 3.
			series.other = true
			if err := s.observeTimestamp(value, 3); err != nil {
				return err
			}
		default:
			series.other = true
		}
	}
	series.refsTo, series.samplesTo = int32(len(s.refs)), int32(len(s.floats))
	if (series.refsTo-series.refsAt)%2 != 0 {
		return errMalformedRW2
	}
	s.series = append(s.series, series)
	return nil
}

// observeTimestamp takes the varint field of message into the record's oldest timestamp.
func (s *rw2Source) observeTimestamp(message []byte, timestampField uint64) error {
	for len(message) > 0 {
		field, wire, value, next, ok := protoField(message)
		if !ok {
			return errMalformedRW2
		}
		message = next
		if field == timestampField && wire == 0 {
			timestamp, _ := binary.Uvarint(value)
			s.minTimestamp = min(s.minTimestamp, int64(timestamp))
		}
	}
	return nil
}

func (s *rw2Source) readMetadata(message []byte) (rw2Metadata, error) {
	var metadata rw2Metadata
	for len(message) > 0 {
		field, wire, value, next, ok := protoField(message)
		if !ok {
			return metadata, errMalformedRW2
		}
		message = next
		if wire != 0 {
			continue
		}
		number, _ := binary.Uvarint(value)
		switch field {
		case 1:
			metadata.metricType = mimirpb.MetricMetadata_MetricType(number)
		case 3, 4:
			symbol, ok := s.symbol(uint32(number))
			if !ok {
				return metadata, errMalformedRW2
			}
			if field == 3 {
				metadata.help = symbol
			} else {
				metadata.unit = symbol
			}
		}
	}
	return metadata, nil
}

// protoField reads one field of a protobuf message: for a varint, value holds its encoding, for a fixed64 its eight
// bytes, and for a length-delimited field its bytes.
func protoField(data []byte) (field uint64, wire uint64, value, rest []byte, ok bool) {
	tag, size := binary.Uvarint(data)
	if size <= 0 {
		return 0, 0, nil, nil, false
	}
	data = data[size:]
	field, wire = tag>>3, tag&7
	switch wire {
	case 0:
		_, size := binary.Uvarint(data)
		if size <= 0 {
			return 0, 0, nil, nil, false
		}
		return field, wire, data[:size], data[size:], true
	case 1:
		if len(data) < 8 {
			return 0, 0, nil, nil, false
		}
		return field, wire, data[:8], data[8:], true
	case 2:
		length, size := binary.Uvarint(data)
		if size <= 0 || uint64(len(data)-size) < length {
			return 0, 0, nil, nil, false
		}
		data = data[size:]
		return field, wire, data[:length], data[length:], true
	case 5:
		if len(data) < 4 {
			return 0, 0, nil, nil, false
		}
		return field, wire, data[:4], data[4:], true
	}
	return 0, 0, nil, nil, false
}

// RW2Record is the content of a remote write 2.0 record read in place, which AppendRW2 appends the floats of. Its
// strings refer to the content, which it must not outlive.
type RW2Record struct {
	source *rw2Source
}

// ReadRW2 reads a record's content, whose symbol references below symbolOffset are to commonSymbols.
// The caller must keep content immutable until Release and copy any strings it retains beyond that.
func ReadRW2(content []byte, commonSymbols []string, symbolOffset uint32) (*RW2Record, error) {
	source := rw2Sources.Get().(*rw2Source)
	if err := source.read(content, commonSymbols, symbolOffset); err != nil {
		releaseRW2Source(source)
		return nil, err
	}
	return &RW2Record{source: source}, nil
}

func releaseRW2Source(source *rw2Source) {
	// A single symbol can retain the entire symbol table.
	clear(source.symbols)
	clear(source.bodies)
	clear(source.metadata)
	source.common, source.content = nil, nil
	rw2Sources.Put(source)
}

// Release gives back what the record holds; it can't be used after.
func (r *RW2Record) Release() {
	releaseRW2Source(r.source)
	r.source = nil
}

// Len is how many series the record has.
func (r *RW2Record) Len() int { return len(r.source.series) }

// Source is where the request the record has came from.
func (r *RW2Record) Source() mimirpb.WriteRequest_SourceEnum { return r.source.source }

// Complete reports whether the record was read whole: one with fields of its own this doesn't read is only read by
// decoding it.
func (r *RW2Record) Complete() bool { return !r.source.partial }

// MinTimestamp is the oldest timestamp of the record's samples, histograms and exemplars, math.MaxInt64 without any.
func (r *RW2Record) MinTimestamp() int64 { return r.source.minTimestamp }

// Metadata is the metadata of the record's series, as decoding it without deduplicating nor normalizing the metric
// names gives: one for each series with any, in order.
func (r *RW2Record) Metadata() []*mimirpb.MetricMetadata {
	source := r.source
	if len(source.metadata) == 0 {
		return nil
	}
	var pairs [][2]string
	out := make([]*mimirpb.MetricMetadata, 0, len(source.metadata))
	for _, metadata := range source.metadata {
		var name string
		pairs, name = source.pairs(int(metadata.series), pairs[:0])
		if name == "" || metadata.help == "" && metadata.unit == "" && metadata.metricType == 0 {
			continue
		}
		out = append(out, &mimirpb.MetricMetadata{
			MetricFamilyName: strings.Clone(name),
			Help:             strings.Clone(metadata.help),
			Unit:             strings.Clone(metadata.unit),
			Type:             metadata.metricType,
		})
	}
	return out
}

// LabelValue copies only the requested value so callers can keep it after Release.
func (r *RW2Record) LabelValue(index int, name string) string {
	return strings.Clone(r.source.labelValue(index, name))
}

// Series returns the labels and floats of the series at index for use until Release.
func (r *RW2Record) Series(index int) ([]mimirpb.LabelAdapter, []mimirpb.Sample) {
	pairs, _ := r.source.pairs(index, nil)
	adapters := make([]mimirpb.LabelAdapter, len(pairs))
	for i, pair := range pairs {
		adapters[i] = mimirpb.LabelAdapter{Name: pair[0], Value: pair[1]}
	}
	return adapters, r.source.samples(index)
}

// Subset appends to into the content of a record with the series at indices, which are in order, and the record's
// symbols and fields of its own: what decoding only those series needs.
func (r *RW2Record) Subset(indices []int, into []byte) []byte {
	// The exact size first: the symbols are most of a record, which growing the copy would copy again.
	size := 0
	r.subsetFields(indices, func(raw []byte) { size += len(raw) })
	into = slices.Grow(into[:0], size)
	r.subsetFields(indices, func(raw []byte) { into = append(into, raw...) })
	return into
}

// subsetFields calls visit with the encoding of each of the record's fields Subset keeps.
func (r *RW2Record) subsetFields(indices []int, visit func(raw []byte)) {
	rest, series := r.source.content, 0
	for len(rest) > 0 {
		field, _, _, next, _ := protoField(rest)
		raw := rest[:len(rest)-len(next)]
		rest = next
		if field == 5 {
			if len(indices) > 0 && indices[0] == series {
				visit(raw)
				indices = indices[1:]
			}
			series++
			continue
		}
		visit(raw)
	}
}

// AppendRW2 is AppendFloats for the series of a record. Series are identified by their index in the record; leftover
// has the ones it didn't handle, which the caller decodes and appends another way, those with more than floats and the
// later entries of their series among them. Series with nothing to append are neither.
func (e *Engine) AppendRW2(record *RW2Record, minTimestampMs, maxTimestampMs, ingestedAtMs int64, otlp bool, sink FloatSink) (leftover []int, ingested int, err error) {
	source := record.source
	// Pooled with the source: a record's own slice was most of what appending its floats allocated.
	fast := slices.Grow(source.fast[:0], len(source.series))
	for index := range source.series {
		switch series := &source.series[index]; {
		case series.other:
			leftover = append(leftover, index)
		case series.samplesTo > series.samplesAt:
			fast = append(fast, index)
		}
	}
	rest, ingested, err := e.appendFloats(source, fast, leftover, minTimestampMs, maxTimestampMs, ingestedAtMs, otlp, sink)
	source.fast = fast[:0]
	if len(rest) > 0 && &rest[0] == &fast[0] {
		// The leftover may outlive the record, whose source goes back to the pool.
		rest = slices.Clone(rest)
	}
	if len(leftover) == 0 {
		return rest, ingested, err
	}
	leftover = append(leftover, rest...)
	slices.Sort(leftover)
	return leftover, ingested, err
}

// prepare hashes the series' labels without encoding them, which sameLabels compares the entries of its hash with
// through matches: encoding them looked each value up among the interned values, which most of ingesting was.
func (s *rw2Source) prepare(index int, hashBytes []byte) ([]byte, string, uint64, bool) {
	series := &s.series[index]
	refs := s.refs[series.refsAt:series.refsTo]
	var metric string
	for at := 0; at+1 < len(refs); at += 2 {
		name, _ := s.symbol(refs[at])
		value, _ := s.symbol(refs[at+1])
		id := s.nameIDs[refs[at]]
		if id == 0 {
			id = absentName
			if known, ok := labels.Lookup(name); ok {
				id = known + 1
			}
			s.nameIDs[refs[at]] = id
		}
		if id == absentName {
			return hashBytes, "", 0, false
		}
		if name == metricNameLabel {
			metric = value
		}
		hashBytes = labels.AppendHashPair(hashBytes, name, value)
	}
	return hashBytes, metric, xxhash.Sum64(hashBytes), true
}

// matches reports whether l are the labels of the series at index, which prepare found the names of. Raw values
// compare as bytes, and an interned one by reading it: a symbol found to be one is remembered for the record's other
// series.
func (s *rw2Source) matches(index int, l labels.Labels) bool {
	series := &s.series[index]
	refs := s.refs[series.refsAt:series.refsTo]
	rest := string(l)
	for at := 0; at+1 < len(refs); at += 2 {
		if len(rest) == 0 {
			return false
		}
		var name uint32
		var tag uint64
		name, tag, rest = labels.NextEncoded(rest)
		if name+1 != s.nameIDs[refs[at]] {
			return false
		}
		value, _ := s.symbol(refs[at+1])
		if tag&1 == 0 {
			size := tag >> 1
			if size != uint64(len(value)) || rest[:size] != value {
				return false
			}
			rest = rest[size:]
			continue
		}
		if !s.isShared(refs[at+1], name, tag, value) {
			return false
		}
	}
	return len(rest) == 0
}

// isShared reports whether value, of symbol, is the interned value of name that tag has.
func (s *rw2Source) isShared(symbol, name uint32, tag uint64, value string) bool {
	if int(symbol) >= len(s.valueTags) || tag > math.MaxUint32 {
		return labels.IsSharedValue(name, tag>>1, value)
	}
	if cached := s.valueTags[symbol]; uint32(cached>>32) == name+1 {
		return uint64(uint32(cached)) == tag
	}
	if !labels.IsSharedValue(name, tag>>1, value) {
		return false
	}
	s.valueTags[symbol] = uint64(name+1)<<32 | tag
	return true
}

func (s *rw2Source) appendKey(dst []byte, symbol, name uint32, value string) []byte {
	if int(symbol) >= len(s.valueTags) {
		return labels.AppendKnownPair(dst, name, value)
	}
	cached := s.valueTags[symbol]
	tag := uint64(uint32(cached))
	if uint32(cached>>32) != name+1 {
		tag = labels.KnownValueTag(name, value)
		if tag <= math.MaxUint32 {
			s.valueTags[symbol] = uint64(name+1)<<32 | tag
		}
	}
	dst = labels.PutVarint(dst, uint64(name))
	dst = labels.PutVarint(dst, tag)
	if tag&1 == 0 {
		dst = append(dst, value...)
	}
	return dst
}
