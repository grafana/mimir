// SPDX-License-Identifier: AGPL-3.0-only

package compactor

import (
	"errors"

	"github.com/google/uuid"
	"github.com/thanos-io/objstore"

	"github.com/grafana/mimir/pkg/compactor/backfill"
	"github.com/grafana/mimir/pkg/storage/bucket"
)

var errBackfillJobNotImplemented = errors.New("backfill job is not implemented")

const jobTypeBackfillPhasePlan = "backfill_phase_plan"

func backfillTenantBucket(c *MultitenantCompactor, tenant string) objstore.Bucket {
	return bucket.NewUserBucketClient(tenant, bucket.NewPrefixedBucketClient(c.bucketClient, backfill.BucketPrefix), c.cfgProvider)
}

func backfillDataBucket(c *MultitenantCompactor, tenant string, backfillID uuid.UUID) objstore.Bucket {
	return bucket.NewPrefixedBucketClient(backfillTenantBucket(c, tenant), backfill.DataPrefix(backfillID))
}
