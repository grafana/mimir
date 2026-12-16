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

// IngestRecord delivers a Kafka record through the tenant's write lifecycle.
// A single series or metadata entry cannot be split. If it exceeds MaxInflightPushRequestsBytes
// on its own, we fail before writing any part of the record. To avoid data loss, the consumer
// retries the record and cannot advance past it until the limit is raised or disabled.
func (i *Ingester) IngestRecord(ctx context.Context, content []byte, version int) error {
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

	var maxPushBytes int64
	if limits := i.getInstanceLimits(); limits != nil {
		maxPushBytes = limits.MaxInflightPushRequestsBytes
	}

	// Only existing tenants can read records directly. The decoded path creates the
	// tenant after checking admission, and avoids opening storage for metadata-only writes.
	// A whole record larger than the limit would fail admission on every retry.
	if db := i.getTSDB(userID); db != nil && (maxPushBytes <= 0 || int64(len(content)) <= maxPushBytes) {
		if record := db.engine().ReadRecord(content, version); record != nil {
			// Admission charges the engine's size, which can exceed the wire length.
			if maxPushBytes <= 0 || record.size() <= maxPushBytes {
				// Keep the record bound to the engine that parsed it even if idle cleanup
				// races this write. The append lock rejects writes to the closing engine.
				if err := i.pushWithCleanup(ctx, db, record, record.Release); err != nil {
					return mapPushErrorToErrorWithStatus(err)
				}
				return nil
			}
			record.Release()
		}
	}

	var req mimirpb.PreallocWriteRequest
	if err := ingest.DeserializeRecordContent(content, &req, version); err != nil {
		req.FreeBuffer()
		mimirpb.ReuseSlice(req.Timeseries)
		return fmt.Errorf("%w: %w", ingest.ErrMalformedRecord, err)
	}
	if maxPushBytes > 0 && (len(req.Timeseries) > 0 || len(req.Metadata) > 0) {
		if size := req.Size(); int64(size) > maxPushBytes {
			defer mimirpb.ReuseSlice(req.Timeseries)
			defer req.FreeBuffer()
			return i.pushSplitRecord(ctx, &req.WriteRequest, size, int(maxPushBytes))
		}
	}
	return i.PushToStorageAndReleaseRequest(ctx, &req.WriteRequest)
}

func (i *Ingester) pushSplitRecord(ctx context.Context, req *mimirpb.WriteRequest, size, maxPushBytes int) error {
	parts := mimirpb.SplitWriteRequestByMaxMarshalSize(req, size, maxPushBytes)

	// The splitter keeps individual entries intact. Check all parts before any writes to
	// avoid repeatedly ingesting a prefix of a record that cannot fit the limit.
	largest := 0
	for _, part := range parts {
		largest = max(largest, part.Size())
	}
	if largest > maxPushBytes {
		i.metrics.rejected.WithLabelValues(reasonIngesterMaxInflightPushRequestsBytes).Inc()
		return mapPushErrorToErrorWithStatus(fmt.Errorf("Kafka record contains a series or metadata entry requiring a push of %d bytes, above the limit of %d bytes: %w", largest, maxPushBytes, errMaxInflightRequestsBytesReached))
	}

	var firstClientErr error
	for _, part := range parts {
		// The split requests borrow from the original buffer. Its owner releases it once.
		err := i.PushWithCleanup(ctx, part, func() {})
		if err == nil {
			continue
		}
		err = mapPushErrorToErrorWithStatus(err)
		if !mimirpb.IsClientError(err) {
			return err
		}
		// The Kafka consumer skips records with client errors. Give the remaining parts
		// a chance to write their valid data before returning that error.
		if firstClientErr == nil {
			firstClientErr = err
		}
	}
	return firstClientErr
}

var _ ingest.RecordIngester = (*Ingester)(nil)
