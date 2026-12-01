// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"context"
	"fmt"
	"runtime/pprof"

	"github.com/grafana/dskit/tenant"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/ingest"
)

// directIngester is the Kafka record ingester for engines that read records themselves.
// Other engines leave it out of the reader, so their records keep the decoded path.
type directIngester struct {
	i *Ingester
}

func (d directIngester) IngestRecord(ctx context.Context, content []byte, version int) error {
	userID, err := tenant.TenantID(ctx)
	if err != nil {
		return mapPushErrorToErrorWithStatus(err)
	}

	// Same labels as ProfilingWrapper puts on the decoded path.
	if isTraceSampled(ctx) {
		defer pprof.SetGoroutineLabels(ctx)
		ctx = pprof.WithLabels(ctx, pprof.Labels("userID", userID))
		pprof.SetGoroutineLabels(ctx)
	}

	// Only existing tenants can read records directly. The decoded path creates the
	// tenant after checking admission, and avoids opening storage for metadata-only writes.
	if db := d.i.getTSDB(userID); db != nil {
		if engine, ok := db.engine().(directIngestEngine); ok {
			if record := engine.ReadRecord(content, version); record != nil {
				// Keep the record bound to the engine that parsed it even if idle cleanup
				// races this write. The append lock rejects writes to the closing engine.
				if err := d.i.pushWithCleanup(ctx, db, record, record.Release); err != nil {
					return mapPushErrorToErrorWithStatus(err)
				}
				return nil
			}
		}
	}

	var req mimirpb.PreallocWriteRequest
	if err := ingest.DeserializeRecordContent(content, &req, version); err != nil {
		req.FreeBuffer()
		mimirpb.ReuseSlice(req.Timeseries)
		return fmt.Errorf("%w: %w", ingest.ErrMalformedRecord, err)
	}
	return d.i.PushToStorageAndReleaseRequest(ctx, &req.WriteRequest)
}

var _ ingest.RecordIngester = directIngester{}
