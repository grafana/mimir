// SPDX-License-Identifier: AGPL-3.0-only

package compactor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/google/uuid"
	"github.com/oklog/ulid/v2"
	"github.com/thanos-io/objstore"

	"github.com/grafana/mimir/pkg/compactor/backfill"
	"github.com/grafana/mimir/pkg/compactor/scheduler/compactorschedulerpb"
	"github.com/grafana/mimir/pkg/storage/bucket"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
	"github.com/grafana/mimir/pkg/storage/tsdb/block/blockvalidation"
)

const jobTypeBackfillValidate = "backfill_validate"

var (
	errBackfillBlockJobMissing     = errors.New("backfill block job is missing")
	errBackfillBlockHasNoMeta      = errors.New("block has no meta.json")
	errBackfillBlockExistsInTenant = errors.New("block already exists or is marked in tenant storage")
)

func (e *schedulerExecutor) executeBackfillValidateJob(ctx context.Context, c *MultitenantCompactor, compactDir string, spec *compactorschedulerpb.JobSpec) (compactorschedulerpb.UpdateType, error) {
	if spec.BackfillBlock == nil {
		return compactorschedulerpb.UPDATE_TYPE_ABANDON, errBackfillBlockJobMissing
	}
	backfillID, err := backfill.ParseID(spec.BackfillBlock.BackfillId)
	if err != nil {
		return compactorschedulerpb.UPDATE_TYPE_ABANDON, fmt.Errorf("invalid backfill ID: %w", err)
	}
	var blockID ulid.ULID
	if err := blockID.UnmarshalBinary(spec.BackfillBlock.BlockId); err != nil {
		return compactorschedulerpb.UPDATE_TYPE_ABANDON, fmt.Errorf("invalid block ID: %w", err)
	}
	tenant := spec.Tenant
	backfillBkt := backfill.TenantBucket(c.bucketClient, tenant, c.cfgProvider)
	logger := log.With(e.logger, "user", tenant, "backfill_id", backfillID, "block", blockID)
	startTime := time.Now()

	update, err := validateBackfillBlock(ctx, logger, backfillBkt, bucket.NewUserBucketClient(tenant, c.bucketClient, c.cfgProvider), backfillID, blockID, compactDir, blockvalidation.CheckBlockOnDiskOptions{
		CheckChunks:       c.cfgProvider.CompactorBlockUploadVerifyChunks(tenant),
		MaxBlockSizeBytes: c.cfgProvider.CompactorBlockUploadMaxBlockSizeBytes(tenant),
	})
	if update == compactorschedulerpb.UPDATE_TYPE_COMPLETE {
		c.jobDuration.WithLabelValues(jobTypeBackfillValidate, "").Observe(time.Since(startTime).Seconds())
	}
	return update, err
}

func validateBackfillBlock(ctx context.Context, logger log.Logger, backfillBkt, tenantBkt objstore.Bucket, backfillID uuid.UUID, blockID ulid.ULID, dir string, opts blockvalidation.CheckBlockOnDiskOptions) (compactorschedulerpb.UpdateType, error) {
	dataBkt := backfill.DataBucket(backfillBkt, backfillID)
	err := checkBackfillBlock(ctx, logger, dataBkt, tenantBkt, blockID, dir, opts)
	var invalid invalidBackfillBlockError
	blockInvalid := errors.As(err, &invalid)
	if err != nil && !blockInvalid {
		return compactorschedulerpb.UPDATE_TYPE_REASSIGN, err
	}

	phase, _, err := backfill.CurrentPhase(ctx, backfillBkt, backfillID)
	if errors.Is(err, backfill.ErrBackfillNotFound) || (err == nil && phase != backfill.PhaseValidate) {
		level.Info(logger).Log("msg", "backfill is no longer in the validate phase, abandoning the job", "phase", phase)
		return compactorschedulerpb.UPDATE_TYPE_ABANDON, nil
	}
	if err != nil {
		return compactorschedulerpb.UPDATE_TYPE_REASSIGN, err
	}

	if blockInvalid {
		reason := fmt.Sprintf("block %s: %s", blockID, invalid.err)
		if err := backfill.CreatePhaseMarker(ctx, backfillBkt, backfillID, backfill.PhaseFailed, backfill.PhaseMarker{At: time.Now(), Reason: reason}); err != nil {
			return compactorschedulerpb.UPDATE_TYPE_REASSIGN, errors.Join(err, invalid.err)
		}
		level.Warn(logger).Log("msg", "backfill block failed validation, the backfill has failed", "reason", invalid.err)
		return compactorschedulerpb.UPDATE_TYPE_COMPLETE, nil
	}

	if err := dataBkt.Upload(ctx, backfill.BlockValidatedMarkerPath(blockID), strings.NewReader("{}")); err != nil {
		return compactorschedulerpb.UPDATE_TYPE_REASSIGN, fmt.Errorf("failed to write validated marker: %w", err)
	}
	level.Info(logger).Log("msg", "backfill block validated")
	return compactorschedulerpb.UPDATE_TYPE_COMPLETE, nil
}

type invalidBackfillBlockError struct {
	err error
}

func (e invalidBackfillBlockError) Error() string {
	return e.err.Error()
}

func checkBackfillBlock(ctx context.Context, logger log.Logger, dataBkt, tenantBkt objstore.Bucket, blockID ulid.ULID, dir string, opts blockvalidation.CheckBlockOnDiskOptions) error {
	meta, err := readBackfillBlockMeta(ctx, dataBkt, blockID)
	if err != nil {
		return err
	}

	if err := checkBackfillBlockNotInTenant(ctx, tenantBkt, blockID); err != nil {
		return err
	}

	if err := blockvalidation.CheckMaxBlockSize(meta.Thanos.Files, opts.MaxBlockSizeBytes); err != nil {
		return invalidBackfillBlockError{err}
	}

	blockDir := filepath.Join(dir, blockID.String())
	if err := os.RemoveAll(blockDir); err != nil {
		return fmt.Errorf("failed to clear block directory: %w", err)
	}
	defer func() {
		if err := os.RemoveAll(blockDir); err != nil {
			level.Warn(logger).Log("msg", "failed to remove block directory", "path", blockDir, "err", err)
		}
	}()
	for _, f := range meta.Thanos.Files {
		dst := filepath.Join(blockDir, filepath.FromSlash(f.RelPath))
		if err := os.MkdirAll(filepath.Dir(dst), 0o750); err != nil {
			return fmt.Errorf("failed to create block directory: %w", err)
		}
		if err := objstore.DownloadFile(ctx, logger, dataBkt, path.Join(blockID.String(), f.RelPath), dst); err != nil {
			if dataBkt.IsObjNotFoundErr(err) {
				return invalidBackfillBlockError{fmt.Errorf("missing block file %s", f.RelPath)}
			}
			return fmt.Errorf("failed to download block: %w", err)
		}
	}

	err = blockvalidation.CheckBlockOnDisk(ctx, logger, blockDir, meta, opts)
	if err == nil || ctx.Err() != nil {
		return err
	}
	var errno syscall.Errno
	if errors.As(err, &errno) && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return invalidBackfillBlockError{errors.New(strings.ReplaceAll(err.Error(), blockDir+string(filepath.Separator), ""))}
}

func readBackfillBlockMeta(ctx context.Context, bkt objstore.BucketReader, blockID ulid.ULID) (*block.Meta, error) {
	r, err := bkt.Get(ctx, path.Join(blockID.String(), block.MetaFilename))
	if err != nil {
		if bkt.IsObjNotFoundErr(err) {
			return nil, invalidBackfillBlockError{errBackfillBlockHasNoMeta}
		}
		return nil, fmt.Errorf("failed to read block meta: %w", err)
	}
	defer r.Close()
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read block meta: %w", err)
	}

	meta, err := block.ReadMeta(io.NopCloser(bytes.NewReader(data)))
	if err != nil {
		return nil, invalidBackfillBlockError{fmt.Errorf("invalid block meta: %w", err)}
	}
	return meta, nil
}

func checkBackfillBlockNotInTenant(ctx context.Context, bkt objstore.BucketReader, blockID ulid.ULID) error {
	for _, name := range []string{block.DeletionMarkFilepath(blockID), block.NoCompactMarkFilepath(blockID)} {
		exists, err := bkt.Exists(ctx, name)
		if err != nil {
			return fmt.Errorf("failed to check %s in tenant storage: %w", name, err)
		}
		if exists {
			return invalidBackfillBlockError{errBackfillBlockExistsInTenant}
		}
	}

	exists := false
	err := bkt.Iter(ctx, blockID.String(), func(string) error {
		exists = true
		return nil
	})
	if err != nil {
		return fmt.Errorf("failed to list block in tenant storage: %w", err)
	}
	if exists {
		return invalidBackfillBlockError{errBackfillBlockExistsInTenant}
	}
	return nil
}
