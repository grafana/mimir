// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/storage/tsdb/bucketindex/index_test.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package bucketindex

import (
	"slices"
	"testing"

	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/stretchr/testify/assert"

	"github.com/grafana/mimir/pkg/storage/tsdb/block"
)

func TestIndex_RemoveBlock(t *testing.T) {
	block1 := ulid.MustNew(1, nil)
	block2 := ulid.MustNew(2, nil)
	block3 := ulid.MustNew(3, nil)
	idx := &Index{
		Blocks:             Blocks{{ID: block1}, {ID: block2}, {ID: block3}},
		BlockDeletionMarks: BlockDeletionMarks{{ID: block2}, {ID: block3}},
	}

	idx.RemoveBlock(block2)
	assert.ElementsMatch(t, []ulid.ULID{block1, block3}, idx.Blocks.GetULIDs())
	assert.ElementsMatch(t, []ulid.ULID{block3}, idx.BlockDeletionMarks.GetULIDs())
}

func TestIndex_RemoveBlockFunc(t *testing.T) {
	block1 := ulid.MustNew(1, nil)
	block2 := ulid.MustNew(2, nil)
	block3 := ulid.MustNew(3, nil)
	block4 := ulid.MustNew(4, nil)
	unknown := ulid.MustNew(5, nil)

	newIndex := func() *Index {
		return &Index{
			Blocks:             Blocks{{ID: block1}, {ID: block2}, {ID: block3}, {ID: block4}},
			BlockDeletionMarks: BlockDeletionMarks{{ID: block2}, {ID: block3}, {ID: block4}},
		}
	}

	tests := map[string]struct {
		remove             []ulid.ULID
		expectedBlocks     []ulid.ULID
		expectedDelMarkIDs []ulid.ULID
	}{
		"remove nothing": {
			remove:             nil,
			expectedBlocks:     []ulid.ULID{block1, block2, block3, block4},
			expectedDelMarkIDs: []ulid.ULID{block2, block3, block4},
		},
		"remove single block": {
			remove:             []ulid.ULID{block2},
			expectedBlocks:     []ulid.ULID{block1, block3, block4},
			expectedDelMarkIDs: []ulid.ULID{block3, block4},
		},
		"remove multiple blocks": {
			remove:             []ulid.ULID{block1, block3, unknown},
			expectedBlocks:     []ulid.ULID{block2, block4},
			expectedDelMarkIDs: []ulid.ULID{block2, block4},
		},
		"remove all blocks": {
			remove:             []ulid.ULID{block1, block2, block3, block4},
			expectedBlocks:     []ulid.ULID{},
			expectedDelMarkIDs: []ulid.ULID{},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			idx := newIndex()
			idx.RemoveBlockFunc(func(id ulid.ULID) bool { return slices.Contains(tc.remove, id) })
			assert.Equal(t, tc.expectedBlocks, idx.Blocks.GetULIDs())
			assert.Equal(t, tc.expectedDelMarkIDs, idx.BlockDeletionMarks.GetULIDs())
		})
	}
}

func TestDetectBlockSegmentsFormat(t *testing.T) {
	tests := map[string]struct {
		meta           block.Meta
		expectedFormat string
		expectedNum    int
	}{
		"meta.json without SegmentFiles and Files": {
			meta:           block.Meta{},
			expectedFormat: SegmentsFormatUnknown,
			expectedNum:    0,
		},
		"meta.json with SegmentFiles, 0 based 6 digits": {
			meta: block.Meta{
				Thanos: block.ThanosMeta{
					SegmentFiles: []string{
						"000000",
						"000001",
						"000002",
					},
				},
			},
			expectedFormat: SegmentsFormatUnknown,
			expectedNum:    0,
		},
		"meta.json with SegmentFiles, 1 based 6 digits": {
			meta: block.Meta{
				Thanos: block.ThanosMeta{
					SegmentFiles: []string{
						"000001",
						"000002",
						"000003",
					},
				},
			},
			expectedFormat: SegmentsFormat1Based6Digits,
			expectedNum:    3,
		},
		"meta.json with SegmentFiles, 1 based 6 digits but non consecutive": {
			meta: block.Meta{
				Thanos: block.ThanosMeta{
					SegmentFiles: []string{
						"000001",
						"000003",
						"000004",
					},
				},
			},
			expectedFormat: SegmentsFormatUnknown,
			expectedNum:    0,
		},
		"meta.json with Files, 0 based 6 digits": {
			meta: block.Meta{
				Thanos: block.ThanosMeta{
					Files: []block.File{
						{RelPath: "index"},
						{RelPath: "chunks/000000"},
						{RelPath: "chunks/000001"},
						{RelPath: "chunks/000002"},
						{RelPath: "tombstone"},
					},
				},
			},
			expectedFormat: SegmentsFormatUnknown,
			expectedNum:    0,
		},
		"meta.json with Files, 1 based 6 digits": {
			meta: block.Meta{
				Thanos: block.ThanosMeta{
					Files: []block.File{
						{RelPath: "index"},
						{RelPath: "chunks/000001"},
						{RelPath: "chunks/000002"},
						{RelPath: "chunks/000003"},
						{RelPath: "tombstone"},
					},
				},
			},
			expectedFormat: SegmentsFormat1Based6Digits,
			expectedNum:    3,
		},
		"meta.json with Files, 1 based 6 digits but non consecutive": {
			meta: block.Meta{
				Thanos: block.ThanosMeta{
					Files: []block.File{
						{RelPath: "index"},
						{RelPath: "chunks/000001"},
						{RelPath: "chunks/000003"},
						{RelPath: "chunks/000004"},
						{RelPath: "tombstone"},
					},
				},
			},
			expectedFormat: SegmentsFormatUnknown,
			expectedNum:    0,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			actualFormat, actualNum := detectBlockSegmentsFormat(testData.meta)
			assert.Equal(t, testData.expectedFormat, actualFormat)
			assert.Equal(t, testData.expectedNum, actualNum)
		})
	}
}

func TestBlockFromThanosMeta(t *testing.T) {
	blockID := ulid.MustNew(1, nil)

	tests := map[string]struct {
		meta     block.Meta
		expected Block
	}{
		"meta.json without SegmentFiles and Files": {
			meta: block.Meta{
				BlockMeta: tsdb.BlockMeta{
					ULID:    blockID,
					MinTime: 10,
					MaxTime: 20,
					Compaction: tsdb.BlockMetaCompaction{
						Level: 1,
					},
				},
				Thanos: block.ThanosMeta{
					Source: block.SourceType("test"),
				},
			},
			expected: Block{
				ID:              blockID,
				MinTime:         10,
				MaxTime:         20,
				SegmentsFormat:  SegmentsFormatUnknown,
				SegmentsNum:     0,
				Source:          "test",
				CompactionLevel: 1,
			},
		},
		"meta.json with SegmentFiles": {
			meta: block.Meta{
				BlockMeta: tsdb.BlockMeta{
					ULID:    blockID,
					MinTime: 10,
					MaxTime: 20,
					Compaction: tsdb.BlockMetaCompaction{
						Level: 1,
						Hints: []string{tsdb.CompactionHintFromOutOfOrder},
					},
				},
				Thanos: block.ThanosMeta{
					SegmentFiles: []string{
						"000001",
						"000002",
						"000003",
					},
					Source: block.SourceType("test"),
				},
			},
			expected: Block{
				ID:              blockID,
				MinTime:         10,
				MaxTime:         20,
				SegmentsFormat:  SegmentsFormat1Based6Digits,
				SegmentsNum:     3,
				Source:          "test",
				CompactionLevel: 1,
				OutOfOrder:      true,
			},
		},
		"meta.json with Files": {
			meta: block.Meta{
				BlockMeta: tsdb.BlockMeta{
					ULID:    blockID,
					MinTime: 10,
					MaxTime: 20,
				},
				Thanos: block.ThanosMeta{
					Files: []block.File{
						{RelPath: "index"},
						{RelPath: "chunks/000001"},
						{RelPath: "chunks/000002"},
						{RelPath: "chunks/000003"},
						{RelPath: "tombstone"},
					},
				},
			},
			expected: Block{
				ID:             blockID,
				MinTime:        10,
				MaxTime:        20,
				SegmentsFormat: SegmentsFormat1Based6Digits,
				SegmentsNum:    3,
			},
		},
		"meta.json with external labels, no compactor shard ID": {
			meta: block.Meta{
				BlockMeta: tsdb.BlockMeta{
					ULID:    blockID,
					MinTime: 10,
					MaxTime: 20,
				},
				Thanos: block.ThanosMeta{
					Labels: map[string]string{
						"a": "b",
						"c": "d",
					},
				},
			},
			expected: Block{
				ID:      blockID,
				MinTime: 10,
				MaxTime: 20,
				Labels: map[string]string{
					"a": "b",
					"c": "d",
				},
			},
		},
		"meta.json with external labels, with compactor shard ID": {
			meta: block.Meta{
				BlockMeta: tsdb.BlockMeta{
					ULID:    blockID,
					MinTime: 10,
					MaxTime: 20,
				},
				Thanos: block.ThanosMeta{
					Labels: map[string]string{
						"a":                                 "b",
						"c":                                 "d",
						block.CompactorShardIDExternalLabel: "10_of_20",
					},
				},
			},
			expected: Block{
				ID:               blockID,
				MinTime:          10,
				MaxTime:          20,
				CompactorShardID: "10_of_20",
				Labels: map[string]string{
					"a":                                 "b",
					"c":                                 "d",
					block.CompactorShardIDExternalLabel: "10_of_20",
				},
			},
		},
		"meta.json with external labels, with invalid shard ID": {
			meta: block.Meta{
				BlockMeta: tsdb.BlockMeta{
					ULID:    blockID,
					MinTime: 10,
					MaxTime: 20,
				},
				Thanos: block.ThanosMeta{
					Labels: map[string]string{
						"a":                                 "b",
						"c":                                 "d",
						block.CompactorShardIDExternalLabel: "some weird value",
					},
				},
			},
			expected: Block{
				ID:               blockID,
				MinTime:          10,
				MaxTime:          20,
				CompactorShardID: "some weird value",
				Labels: map[string]string{
					"a":                                 "b",
					"c":                                 "d",
					block.CompactorShardIDExternalLabel: "some weird value",
				},
			},
		},
		"meta.json with NumSeries": {
			meta: block.Meta{
				BlockMeta: tsdb.BlockMeta{
					ULID:    blockID,
					MinTime: 10,
					MaxTime: 20,
					Stats: tsdb.BlockStats{
						NumSeries: 12345,
					},
					Compaction: tsdb.BlockMetaCompaction{
						Level: 1,
					},
				},
				Thanos: block.ThanosMeta{
					Source: block.SourceType("test"),
				},
			},
			expected: Block{
				ID:              blockID,
				MinTime:         10,
				MaxTime:         20,
				SegmentsFormat:  SegmentsFormatUnknown,
				SegmentsNum:     0,
				Source:          "test",
				CompactionLevel: 1,
				NumSeries:       12345,
			},
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			assert.Equal(t, testData.expected, *BlockFromThanosMeta(testData.meta))
		})
	}
}

func TestBlock_Within(t *testing.T) {
	tests := []struct {
		block    *Block
		minT     int64
		maxT     int64
		expected bool
	}{
		{
			block:    &Block{MinTime: 10, MaxTime: 20},
			minT:     5,
			maxT:     9,
			expected: false,
		}, {
			block:    &Block{MinTime: 10, MaxTime: 20},
			minT:     5,
			maxT:     10,
			expected: true,
		}, {
			block:    &Block{MinTime: 10, MaxTime: 20},
			minT:     5,
			maxT:     10,
			expected: true,
		}, {
			block:    &Block{MinTime: 10, MaxTime: 20},
			minT:     11,
			maxT:     13,
			expected: true,
		}, {
			block:    &Block{MinTime: 10, MaxTime: 20},
			minT:     19,
			maxT:     21,
			expected: true,
		}, {
			block:    &Block{MinTime: 10, MaxTime: 20},
			minT:     20,
			maxT:     21,
			expected: false,
		},
	}

	for _, tc := range tests {
		assert.Equal(t, tc.expected, tc.block.Within(tc.minT, tc.maxT))
	}
}

func TestBlock_ThanosMeta(t *testing.T) {
	blockID := ulid.MustNew(1, nil)

	tests := map[string]struct {
		block    Block
		expected *block.Meta
	}{
		"block with segment files format 1 based 6 digits": {
			block: Block{
				ID:              blockID,
				MinTime:         10,
				MaxTime:         20,
				SegmentsFormat:  SegmentsFormat1Based6Digits,
				SegmentsNum:     3,
				Source:          "test",
				CompactionLevel: 1,
				OutOfOrder:      true,
			},
			expected: &block.Meta{
				BlockMeta: tsdb.BlockMeta{
					ULID:    blockID,
					MinTime: 10,
					MaxTime: 20,
					Version: block.TSDBVersion1,
					Compaction: tsdb.BlockMetaCompaction{
						Level: 1,
						Hints: []string{tsdb.CompactionHintFromOutOfOrder},
					},
				},
				Thanos: block.ThanosMeta{
					Version: block.ThanosVersion1,
					SegmentFiles: []string{
						"000001",
						"000002",
						"000003",
					},
					Source: block.SourceType("test"),
				},
			},
		},
		"block with unknown segment files format": {
			block: Block{
				ID:             blockID,
				MinTime:        10,
				MaxTime:        20,
				SegmentsFormat: SegmentsFormatUnknown,
				SegmentsNum:    0,
			},
			expected: &block.Meta{
				BlockMeta: tsdb.BlockMeta{
					ULID:    blockID,
					MinTime: 10,
					MaxTime: 20,
					Version: block.TSDBVersion1,
				},
				Thanos: block.ThanosMeta{
					Version: block.ThanosVersion1,
				},
			},
		},
		"block with labels": {
			block: Block{
				ID:             blockID,
				MinTime:        10,
				MaxTime:        20,
				SegmentsFormat: SegmentsFormatUnknown,
				SegmentsNum:    0,
				Labels:         map[string]string{"my_key": "0x8413"},
			},
			expected: &block.Meta{
				BlockMeta: tsdb.BlockMeta{
					ULID:    blockID,
					MinTime: 10,
					MaxTime: 20,
					Version: block.TSDBVersion1,
				},
				Thanos: block.ThanosMeta{
					Version: block.ThanosVersion1,
					Labels:  map[string]string{"my_key": "0x8413"},
				},
			},
		},
		"block with NumSeries": {
			block: Block{
				ID:              blockID,
				MinTime:         10,
				MaxTime:         20,
				SegmentsFormat:  SegmentsFormatUnknown,
				SegmentsNum:     0,
				CompactionLevel: 1,
				NumSeries:       12345,
			},
			expected: &block.Meta{
				BlockMeta: tsdb.BlockMeta{
					ULID:    blockID,
					MinTime: 10,
					MaxTime: 20,
					Version: block.TSDBVersion1,
					Stats: tsdb.BlockStats{
						NumSeries: 12345,
					},
					Compaction: tsdb.BlockMetaCompaction{
						Level: 1,
					},
				},
				Thanos: block.ThanosMeta{
					Version: block.ThanosVersion1,
				},
			},
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			assert.Equal(t, testData.expected, testData.block.ThanosMeta())
		})
	}
}

func TestBlockDeletionMark_ThanosDeletionMark(t *testing.T) {
	block1 := ulid.MustNew(1, nil)
	mark := &BlockDeletionMark{ID: block1, DeletionTime: 1}

	assert.Equal(t, &block.DeletionMark{
		ID:           block1,
		Version:      block.DeletionMarkVersion1,
		DeletionTime: 1,
	}, mark.ThanosDeletionMark())
}

func TestBlockDeletionMarks_Clone(t *testing.T) {
	block1 := ulid.MustNew(1, nil)
	block2 := ulid.MustNew(2, nil)
	orig := BlockDeletionMarks{{ID: block1, DeletionTime: 1}, {ID: block2, DeletionTime: 2}}

	// The clone must be identical.
	clone := orig.Clone()
	assert.Equal(t, orig, clone)

	// Changes to the original shouldn't be reflected to the clone.
	orig[0].DeletionTime = -1
	assert.Equal(t, int64(1), clone[0].DeletionTime)
}
