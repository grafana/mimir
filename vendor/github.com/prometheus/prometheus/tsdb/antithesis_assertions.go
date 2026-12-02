// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tsdb

import (
	"slices"

	"github.com/antithesishq/antithesis-sdk-go/assert"

	"github.com/prometheus/prometheus/tsdb/chunks"
)

// Antithesis assertions on the replay of the WAL, the WBL and chunk snapshots. Without the
// enable_antithesis_sdk build tag, every assertion is a no-op.

const maxAssertionExampleRefs = 10

func exampleRefs(refs map[chunks.HeadSeriesRef]struct{}) []uint64 {
	out := make([]uint64, 0, min(len(refs), maxAssertionExampleRefs))
	for ref := range refs {
		out = append(out, uint64(ref))
	}
	slices.Sort(out)
	return out[:min(len(out), maxAssertionExampleRefs)]
}

func exampleRefSlice(refs []chunks.HeadSeriesRef) []uint64 {
	out := make([]uint64, 0, min(len(refs), maxAssertionExampleRefs))
	for _, ref := range refs {
		out = append(out, uint64(ref))
	}
	slices.Sort(out)
	return out[:min(len(out), maxAssertionExampleRefs)]
}

func (h *Head) walReplayDetails(segment int) map[string]any {
	return map[string]any{
		"wal_dir":        h.wal.Dir(),
		"source":         h.walReplaySource,
		"segment":        segment,
		"min_valid_time": h.minValidTime.Load(),
		"last_series_id": h.lastSeriesID.Load(),
	}
}

// assertWALReplayUnknownRefs is called when one call of loadWAL found records of unknown series.
// foundLater are the series whose record came later in the same segment, missing the series
// that no record declares.
func (h *Head) assertWALReplayUnknownRefs(segment int, foundLater []chunks.HeadSeriesRef, missing map[chunks.HeadSeriesRef]struct{}, samples, exemplars, histograms, metadata, tombstones uint64) {
	details := h.walReplayDetails(segment)
	details["samples"] = samples
	details["exemplars"] = exemplars
	details["histograms"] = histograms
	details["metadata"] = metadata
	details["tombstones"] = tombstones
	details["missing_series"] = len(missing)
	details["missing_series_examples"] = exampleRefs(missing)
	details["found_later_series"] = len(foundLater)
	details["found_later_series_examples"] = exampleRefSlice(foundLater)

	if len(missing) > 0 {
		if samples+histograms > 0 {
			assert.Unreachable("WAL replay found samples of series without a series record", details)
		} else {
			assert.Unreachable("WAL replay found exemplars, metadata or tombstones of series without a series record", details)
		}
	}
	if len(foundLater) > 0 {
		assert.Unreachable("WAL replay found records of series before their series record", details)
	}
}

// assertWALReplayFoundPriorSegmentRefs is called when a segment declares series that records of
// an earlier segment, or of the checkpoint, referenced.
func (h *Head) assertWALReplayFoundPriorSegmentRefs(segment int, found []chunks.HeadSeriesRef) {
	details := h.walReplayDetails(segment)
	details["found_series"] = len(found)
	details["found_series_examples"] = exampleRefSlice(found)
	assert.Unreachable("WAL replay found the series record of an earlier segment's unknown series", details)
}

func (h *Head) assertWBLReplayUnknownRefs(missing map[chunks.HeadSeriesRef]struct{}, samples, histograms, mmapMarkers uint64) {
	assert.Unreachable("WBL replay found records of series without a series record", map[string]any{
		"wbl_dir":                 h.wbl.Dir(),
		"min_valid_time":          h.minValidTime.Load(),
		"samples":                 samples,
		"histograms":              histograms,
		"mmap_markers":            mmapMarkers,
		"missing_series":          len(missing),
		"missing_series_examples": exampleRefs(missing),
	})
}

func assertChunkSnapshotReplayUnknownRefs(dir string, unknownRefs int) {
	assert.Unreachable("chunk snapshot replay found records of series without a series record", map[string]any{
		"dir":   dir,
		"count": unknownRefs,
	})
}

// Exploration assertions: situations that lead up to the replay of a WAL with unknown references.

func (h *Head) reachedWALReplayOfCheckpoint(dir string) {
	assert.Reachable("WAL replay loaded a checkpoint", map[string]any{"wal_dir": h.wal.Dir(), "checkpoint": dir})
}

func (h *Head) reachedWALReplayOfDuplicateSeriesRecords(segment, duplicates int) {
	details := h.walReplayDetails(segment)
	details["duplicates"] = duplicates
	assert.Reachable("WAL replay mapped duplicate series records onto one series", details)
}

func (h *Head) reachedWBLReplayOfSegment(segment int) {
	assert.Reachable("WBL replay loaded a segment", map[string]any{"wbl_dir": h.wbl.Dir(), "segment": segment})
}

func (h *Head) reachedCheckpointDroppingSeries(from, to, droppedSeries, totalSeries int, mint int64) {
	assert.Reachable("a WAL checkpoint dropped series records", map[string]any{
		"wal_dir":        h.wal.Dir(),
		"from_segment":   from,
		"to_segment":     to,
		"dropped_series": droppedSeries,
		"total_series":   totalSeries,
		"mint":           mint,
	})
}

func reachedCommitRejectingLoggedSamples(acc *appenderCommitContext) {
	assert.Reachable("a sample logged to the WAL was rejected at commit", map[string]any{
		"float_out_of_order":      acc.floatOOORejected,
		"float_too_old":           acc.floatTooOldRejected,
		"float_out_of_bounds":     acc.floatOOBRejected,
		"histogram_out_of_order":  acc.histoOOORejected,
		"histogram_too_old":       acc.histoTooOldRejected,
		"histogram_out_of_bounds": acc.histoOOBRejected,
	})
}

func reachedAppendToGarbageCollectedSeries() {
	assert.Reachable("an appender recreated a series that GC removed after its lookup", nil)
}

func reachedRedeclaredSeriesRecord() {
	assert.Reachable("an appender logged the series record of a series another appender created", nil)
}

func reachedHeadGCRemovingSeries(caller string, removed int) {
	assert.Reachable("head GC removed series", map[string]any{"caller": caller, "removed": removed})
}
