// SPDX-License-Identifier: AGPL-3.0-only

package compactor

import (
	"errors"
	"fmt"
	"path"

	"github.com/google/uuid"
	"github.com/oklog/ulid/v2"
	"github.com/thanos-io/objstore"

	"github.com/grafana/mimir/pkg/compactor/backfill"
	"github.com/grafana/mimir/pkg/compactor/scheduler/compactorschedulerpb"
	"github.com/grafana/mimir/pkg/storage/bucket"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
)

var (
	errBackfillBlockJobMissing   = errors.New("backfill block job is missing")
	errBackfillJobNotImplemented = errors.New("backfill job is not implemented")
)

const (
	jobTypeBackfillPhasePlan = "backfill_phase_plan"

	backfillValidatedMarkerSuffix = "-validated"
	backfillCopiedMarkerSuffix    = "-copied"
)

func backfillTenantBucket(c *MultitenantCompactor, tenant string) objstore.Bucket {
	return bucket.NewUserBucketClient(tenant, bucket.NewPrefixedBucketClient(c.bucketClient, backfill.BucketPrefix), c.cfgProvider)
}

func backfillStagingBucket(c *MultitenantCompactor, tenant string, backfillID uuid.UUID) objstore.Bucket {
	return bucket.NewPrefixedBucketClient(backfillTenantBucket(c, tenant), backfill.DataPrefix(backfillID))
}

func backfillValidatedMarkerPath(blockID ulid.ULID) string {
	return path.Join(block.MarkersPathname, blockID.String()+backfillValidatedMarkerSuffix)
}

func backfillCopiedMarkerPath(blockID ulid.ULID) string {
	return path.Join(block.MarkersPathname, blockID.String()+backfillCopiedMarkerSuffix)
}

func parseBackfillBlockJob(job *compactorschedulerpb.BackfillBlockJob) (uuid.UUID, ulid.ULID, error) {
	if job == nil {
		return uuid.UUID{}, ulid.ULID{}, errBackfillBlockJobMissing
	}
	backfillID, err := uuid.FromBytes(job.BackfillId)
	if err != nil {
		return uuid.UUID{}, ulid.ULID{}, fmt.Errorf("failed to parse backfill ID: %w", err)
	}
	if backfillID.Variant() != uuid.RFC4122 || backfillID.Version() != 7 {
		return uuid.UUID{}, ulid.ULID{}, fmt.Errorf("backfill ID %s is not a UUIDv7", backfillID)
	}
	var blockID ulid.ULID
	if err := blockID.UnmarshalBinary(job.BlockId); err != nil {
		return uuid.UUID{}, ulid.ULID{}, fmt.Errorf("failed to parse block ID: %w", err)
	}
	return backfillID, blockID, nil
}
