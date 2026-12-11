// SPDX-License-Identifier: AGPL-3.0-only

package compactor

import (
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"testing/iotest"

	"github.com/go-kit/log"
	"github.com/google/uuid"
	dskit_metrics "github.com/grafana/dskit/metrics"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"

	"github.com/grafana/mimir/pkg/compactor/backfill"
	"github.com/grafana/mimir/pkg/compactor/scheduler/compactorschedulerpb"
	"github.com/grafana/mimir/pkg/storage/bucket"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
	"github.com/grafana/mimir/pkg/storage/tsdb/block/blockvalidation"
	"github.com/grafana/mimir/pkg/util/test"
)

func TestValidateBackfillBlock(t *testing.T) {
	errBucket := errors.New("bucket error")
	backfillID := uuid.Must(uuid.NewV7())

	chunk, err := chunks.ChunkFromSamples([]chunks.Sample{test.Sample{TS: 1_000, Val: 1}, test.Sample{TS: 2_000, Val: 2}})
	require.NoError(t, err)
	srcDir := t.TempDir()
	meta, err := block.GenerateBlockFromSpec(srcDir, block.SeriesSpecs{{Labels: labels.FromStrings("__name__", "metric"), Chunks: []chunks.Meta{chunk}}})
	require.NoError(t, err)
	blockID := meta.ULID
	meta.Thanos.Files, err = block.GatherFileStats(filepath.Join(srcDir, blockID.String()))
	require.NoError(t, err)

	blockPath := func(name string) string { return path.Join(blockID.String(), name) }
	dataPath := func(name string) string { return path.Join(backfill.DataPrefix(backfillID), name) }

	cases := map[string]struct {
		setup          func(t *testing.T, data, tenant objstore.Bucket, blockDir string)
		duringDownload func(blockDir string) error
		injectBackfill func(bucket.Operation, string) error
		injectTenant   func(bucket.Operation, string) error
		failMetaRead   bool
		cancelContext  bool
		phases         []backfill.Phase
		opts           blockvalidation.CheckBlockOnDiskOptions
		expectedUpdate compactorschedulerpb.UpdateType
		expectedReason string
		expectedErr    error
	}{
		"valid block": {
			opts:           blockvalidation.CheckBlockOnDiskOptions{CheckChunks: true},
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_COMPLETE,
		},
		"stale files in the block directory": {
			setup: func(t *testing.T, _, _ objstore.Bucket, blockDir string) {
				require.NoError(t, os.MkdirAll(filepath.Join(blockDir, block.IndexFilename), 0o750))
			},
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_COMPLETE,
		},
		"block without meta.json": {
			setup: func(t *testing.T, data, _ objstore.Bucket, _ string) {
				require.NoError(t, data.Delete(t.Context(), blockPath(block.MetaFilename)))
			},
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_COMPLETE,
			expectedReason: "block has no meta.json",
		},
		"meta.json that does not decode": {
			setup: func(t *testing.T, data, _ objstore.Bucket, _ string) {
				require.NoError(t, data.Upload(t.Context(), blockPath(block.MetaFilename), strings.NewReader("{")))
			},
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_COMPLETE,
			expectedReason: "invalid block meta: unexpected EOF",
		},
		"missing index": {
			setup: func(t *testing.T, data, _ objstore.Bucket, _ string) {
				require.NoError(t, data.Delete(t.Context(), blockPath(block.IndexFilename)))
			},
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_COMPLETE,
			expectedReason: "missing block file index",
		},
		"index not in meta.json": {
			setup: func(t *testing.T, data, _ objstore.Bucket, _ string) {
				m := *meta
				m.Thanos.Files = slices.DeleteFunc(slices.Clone(meta.Thanos.Files), func(f block.File) bool { return f.RelPath == block.IndexFilename })
				var buf bytes.Buffer
				require.NoError(t, m.Write(&buf))
				require.NoError(t, data.Upload(t.Context(), blockPath(block.MetaFilename), &buf))
			},
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_COMPLETE,
			expectedReason: "error validating block: open index file: try lock file: open index: no such file or directory",
		},
		"empty file not in meta.json": {
			setup: func(t *testing.T, data, _ objstore.Bucket, _ string) {
				require.NoError(t, data.Upload(t.Context(), blockPath(path.Join(block.ChunksDirname, "000002")), strings.NewReader("")))
			},
			opts:           blockvalidation.CheckBlockOnDiskOptions{CheckChunks: true},
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_COMPLETE,
		},
		"corrupt index": {
			setup: func(t *testing.T, data, _ objstore.Bucket, _ string) {
				attrs, err := data.Attributes(t.Context(), blockPath(block.IndexFilename))
				require.NoError(t, err)
				require.NoError(t, data.Upload(t.Context(), blockPath(block.IndexFilename), bytes.NewReader(make([]byte, attrs.Size))))
			},
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_COMPLETE,
			expectedReason: "error validating block: open index file: invalid magic number 0",
		},
		"block over the maximum size": {
			injectBackfill: bucket.InjectErrorOn(bucket.OpGet, dataPath(blockPath(block.IndexFilename)), errBucket),
			opts:           blockvalidation.CheckBlockOnDiskOptions{MaxBlockSizeBytes: 1},
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_COMPLETE,
			expectedReason: "block exceeds the maximum block size limit of 1 bytes",
		},
		"partial block in tenant storage": {
			setup: func(t *testing.T, _, tenant objstore.Bucket, _ string) {
				require.NoError(t, tenant.Upload(t.Context(), blockPath(path.Join(block.ChunksDirname, "000001")), strings.NewReader("x")))
			},
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_COMPLETE,
			expectedReason: "block already exists or is marked in tenant storage",
		},
		"block marked for deletion in tenant storage": {
			setup: func(t *testing.T, _, tenant objstore.Bucket, _ string) {
				require.NoError(t, tenant.Upload(t.Context(), block.DeletionMarkFilepath(blockID), strings.NewReader("{}")))
			},
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_COMPLETE,
			expectedReason: "block already exists or is marked in tenant storage",
		},
		"block marked for no compaction in tenant storage": {
			setup: func(t *testing.T, _, tenant objstore.Bucket, _ string) {
				require.NoError(t, tenant.Upload(t.Context(), block.NoCompactMarkFilepath(blockID), strings.NewReader("{}")))
			},
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_COMPLETE,
			expectedReason: "block already exists or is marked in tenant storage",
		},
		"meta.json get error": {
			injectBackfill: bucket.InjectErrorOn(bucket.OpGet, dataPath(blockPath(block.MetaFilename)), errBucket),
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_REASSIGN,
			expectedErr:    errBucket,
		},
		"meta.json read error": {
			failMetaRead:   true,
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_REASSIGN,
			expectedErr:    errBucket,
		},
		"tenant storage error": {
			injectTenant:   bucket.InjectErrorOn(bucket.OpIter, blockID.String(), errBucket),
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_REASSIGN,
			expectedErr:    errBucket,
		},
		"block download error": {
			injectBackfill: bucket.InjectErrorOn(bucket.OpGet, dataPath(blockPath(block.IndexFilename)), errBucket),
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_REASSIGN,
			expectedErr:    errBucket,
		},
		"failed marker write error": {
			setup: func(t *testing.T, data, _ objstore.Bucket, _ string) {
				require.NoError(t, data.Delete(t.Context(), blockPath(block.MetaFilename)))
			},
			injectBackfill: bucket.InjectErrorOn(bucket.OpUpload, backfill.PhaseMarkerPath(backfillID, backfill.PhaseFailed), errBucket),
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_REASSIGN,
			expectedErr:    errBucket,
		},
		"validated marker write error": {
			injectBackfill: bucket.InjectErrorOn(bucket.OpUpload, dataPath(backfill.BlockValidatedMarkerPath(blockID)), errBucket),
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_REASSIGN,
			expectedErr:    errBucket,
		},
		"local I/O error": {
			duringDownload: func(blockDir string) error {
				chunksDir := filepath.Join(blockDir, block.ChunksDirname)
				if err := os.MkdirAll(chunksDir, 0o750); err != nil {
					return err
				}
				return os.Symlink("000002", filepath.Join(chunksDir, "000002"))
			},
			opts:           blockvalidation.CheckBlockOnDiskOptions{CheckChunks: true},
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_REASSIGN,
			expectedErr:    syscall.ELOOP,
		},
		"backfill canceled": {
			phases:         []backfill.Phase{backfill.PhaseUpload, backfill.PhaseValidate, backfill.PhaseCanceled},
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_ABANDON,
		},
		"backfill in compact phase and block without meta.json": {
			setup: func(t *testing.T, data, _ objstore.Bucket, _ string) {
				require.NoError(t, data.Delete(t.Context(), blockPath(block.MetaFilename)))
			},
			phases:         []backfill.Phase{backfill.PhaseUpload, backfill.PhaseValidate, backfill.PhaseCompact},
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_ABANDON,
		},
		"unknown backfill": {
			phases:         []backfill.Phase{},
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_ABANDON,
		},
		"phase read error and block without meta.json": {
			setup: func(t *testing.T, data, _ objstore.Bucket, _ string) {
				require.NoError(t, data.Delete(t.Context(), blockPath(block.MetaFilename)))
			},
			injectBackfill: bucket.InjectErrorOn(bucket.OpIter, "phases/", errBucket),
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_REASSIGN,
			expectedErr:    errBucket,
		},
		"canceled context": {
			cancelContext:  true,
			expectedUpdate: compactorschedulerpb.UPDATE_TYPE_REASSIGN,
			expectedErr:    context.Canceled,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			backfillBkt := objstore.NewInMemBucket()
			tenantBkt := objstore.NewInMemBucket()
			data := backfill.DataBucket(backfillBkt, backfillID)
			_, err := block.Upload(t.Context(), log.NewNopLogger(), data, filepath.Join(srcDir, blockID.String()), nil)
			require.NoError(t, err)
			phases := tc.phases
			if phases == nil {
				phases = []backfill.Phase{backfill.PhaseUpload, backfill.PhaseValidate}
			}
			for _, phase := range phases {
				require.NoError(t, backfill.CreatePhaseMarker(t.Context(), backfillBkt, backfillID, phase, backfill.PhaseMarker{}))
			}
			dir := t.TempDir()
			blockDir := filepath.Join(dir, blockID.String())
			if tc.setup != nil {
				tc.setup(t, data, tenantBkt, blockDir)
			}
			objectsBefore := slices.Collect(maps.Keys(backfillBkt.Objects()))

			inject := tc.injectBackfill
			if tc.duringDownload != nil {
				inject = func(op bucket.Operation, name string) error {
					if op == bucket.OpGet && name == dataPath(blockPath(block.IndexFilename)) {
						return tc.duringDownload(blockDir)
					}
					return nil
				}
			}
			var backfillClient objstore.Bucket = &bucket.ErrorInjectedBucketClient{Bucket: backfillBkt, Injector: inject}
			if tc.failMetaRead {
				backfillClient = &failingReadBucket{Bucket: backfillClient, name: dataPath(blockPath(block.MetaFilename)), err: errBucket}
			}
			ctx := t.Context()
			if tc.cancelContext {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}

			tenantClient := &bucket.ErrorInjectedBucketClient{Bucket: tenantBkt, Injector: tc.injectTenant}
			update, err := validateBackfillBlock(ctx, log.NewNopLogger(), backfillClient, tenantClient, backfillID, blockID, dir, tc.opts)
			assert.Equal(t, tc.expectedUpdate, update)
			if tc.expectedErr != nil {
				require.ErrorIs(t, err, tc.expectedErr)
			} else {
				require.NoError(t, err)
			}

			expectedObjects := objectsBefore
			switch {
			case tc.expectedReason != "":
				expectedObjects = append(expectedObjects, backfill.PhaseMarkerPath(backfillID, backfill.PhaseFailed))
				failed, _, readErr := backfill.ReadPhaseMarker(t.Context(), backfillBkt, backfillID, backfill.PhaseFailed)
				require.NoError(t, readErr)
				assert.False(t, failed.At.IsZero())
				assert.Equal(t, "block "+blockID.String()+": "+tc.expectedReason, failed.Reason)
			case update == compactorschedulerpb.UPDATE_TYPE_COMPLETE:
				expectedObjects = append(expectedObjects, dataPath(backfill.BlockValidatedMarkerPath(blockID)))
			}
			assert.ElementsMatch(t, expectedObjects, slices.Collect(maps.Keys(backfillBkt.Objects())))

			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			assert.Empty(t, entries)
		})
	}
}

type failingReadBucket struct {
	objstore.Bucket
	name string
	err  error
}

func (b *failingReadBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	if name == b.name {
		return io.NopCloser(iotest.ErrReader(b.err)), nil
	}
	return b.Bucket.Get(ctx, name)
}

func TestSchedulerExecutor_BackfillValidateJobDuration(t *testing.T) {
	bkt := objstore.NewInMemBucket()
	c, _, _, _, reg := prepareWithConfigProvider(t, makeTestCompactorConfig(t), bkt, newMockConfigProvider())
	c.bucketClient = bkt
	backfillID := uuid.Must(uuid.NewV7())
	backfillBkt := backfill.TenantBucket(bkt, "test-tenant", c.cfgProvider)
	for _, phase := range []backfill.Phase{backfill.PhaseUpload, backfill.PhaseValidate} {
		require.NoError(t, backfill.CreatePhaseMarker(t.Context(), backfillBkt, backfillID, phase, backfill.PhaseMarker{}))
	}
	exec := &schedulerExecutor{logger: log.NewNopLogger()}
	spec := &compactorschedulerpb.JobSpec{
		Tenant:        "test-tenant",
		JobType:       compactorschedulerpb.JOB_TYPE_BACKFILL_VALIDATE,
		BackfillBlock: &compactorschedulerpb.BackfillBlockJob{BackfillId: backfillID[:], BlockId: testBlockID1.Bytes()},
	}
	sampleCount := func() uint64 {
		mfm, err := dskit_metrics.NewMetricFamilyMapFromGatherer(reg)
		require.NoError(t, err)
		hist, err := dskit_metrics.FindHistogramWithNameAndLabels(mfm, "cortex_compactor_job_duration_seconds", "job_type", jobTypeBackfillValidate)
		require.NoError(t, err)
		return hist.GetSampleCount()
	}

	update, err := exec.executeBackfillValidateJob(t.Context(), c, t.TempDir(), spec)
	require.NoError(t, err)
	assert.Equal(t, compactorschedulerpb.UPDATE_TYPE_COMPLETE, update)
	assert.Equal(t, uint64(1), sampleCount())

	update, err = exec.executeBackfillValidateJob(t.Context(), c, t.TempDir(), spec)
	require.NoError(t, err)
	assert.Equal(t, compactorschedulerpb.UPDATE_TYPE_ABANDON, update)
	assert.Equal(t, uint64(1), sampleCount())
}
