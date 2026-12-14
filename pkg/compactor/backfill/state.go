// SPDX-License-Identifier: AGPL-3.0-only

package backfill

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/oklog/ulid/v2"
	"github.com/thanos-io/objstore"

	"github.com/grafana/mimir/pkg/storage/bucket"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
)

type Phase int

const (
	PhaseUpload Phase = iota + 1
	PhaseValidate
	PhaseCompact
	PhaseCopy
	PhaseCanceled
	PhaseFailed
	PhaseSucceeded
)

func (p Phase) String() string {
	switch p {
	case PhaseUpload:
		return "upload"
	case PhaseValidate:
		return "validate"
	case PhaseCompact:
		return "compact"
	case PhaseCopy:
		return "copy"
	case PhaseCanceled:
		return "canceled"
	case PhaseFailed:
		return "failed"
	case PhaseSucceeded:
		return "succeeded"
	}
	return "unknown"
}

func (p Phase) IsFinal() bool {
	return p >= PhaseCanceled
}

func parsePhase(name string) (Phase, bool) {
	for p := PhaseUpload; p <= PhaseSucceeded; p++ {
		if p.String() == name {
			return p, true
		}
	}
	return 0, false
}

const (
	phasesPathPrefix     = "phases"
	dataPathPrefix       = "data"
	phaseMarkerSeparator = "."

	blockValidatedMarkerSuffix = "-validated"
	blockCopiedMarkerSuffix    = "-copied"
)

type PhaseMarker struct {
	At     time.Time `json:"at,omitzero"`
	Reason string    `json:"reason,omitempty"`
}

func PhaseMarkerPath(backfillID uuid.UUID, phase Phase) string {
	return path.Join(phasesPathPrefix, backfillID.String()+phaseMarkerSeparator+phase.String())
}

func DataPrefix(backfillID uuid.UUID) string {
	return path.Join(dataPathPrefix, backfillID.String())
}

func TenantBucket(bkt objstore.Bucket, tenantID string, cfgProvider bucket.TenantConfigProvider) objstore.Bucket {
	return bucket.NewUserBucketClient(tenantID, bucket.NewPrefixedBucketClient(bkt, BucketPrefix), cfgProvider)
}

func DataBucket(tenantBkt objstore.Bucket, backfillID uuid.UUID) objstore.Bucket {
	return bucket.NewPrefixedBucketClient(tenantBkt, DataPrefix(backfillID))
}

func BlockValidatedMarkerPath(blockID ulid.ULID) string {
	return path.Join(block.MarkersPathname, blockID.String()+blockValidatedMarkerSuffix)
}

func BlockCopiedMarkerPath(blockID ulid.ULID) string {
	return path.Join(block.MarkersPathname, blockID.String()+blockCopiedMarkerSuffix)
}

type BlockMarkers struct {
	Validated map[ulid.ULID]struct{}
	Copied    map[ulid.ULID]struct{}
}

func ReadBlockMarkers(ctx context.Context, tenantBkt objstore.Bucket, backfillID uuid.UUID) (BlockMarkers, error) {
	m := BlockMarkers{Validated: map[ulid.ULID]struct{}{}, Copied: map[ulid.ULID]struct{}{}}
	err := DataBucket(tenantBkt, backfillID).Iter(ctx, block.MarkersPathname+objstore.DirDelim, func(name string) error {
		base := path.Base(name)
		blockID, err := ulid.Parse(base[:min(len(base), ulid.EncodedSize)])
		if err != nil {
			return nil
		}
		switch base[ulid.EncodedSize:] {
		case blockValidatedMarkerSuffix:
			m.Validated[blockID] = struct{}{}
		case blockCopiedMarkerSuffix:
			m.Copied[blockID] = struct{}{}
		}
		return nil
	})
	if err != nil {
		return BlockMarkers{}, fmt.Errorf("failed to list block markers: %w", err)
	}
	return m, nil
}

var ErrBackfillNotFound = errors.New("backfill not found")

// CurrentPhase returns the phase of the backfill. It is active if it is the oldest backfill that has not ended.
func CurrentPhase(ctx context.Context, bkt objstore.BucketReader, backfillID uuid.UUID) (phase Phase, active bool, err error) {
	phases, err := listPhases(ctx, bkt)
	if err != nil {
		return 0, false, err
	}
	phase, found := phases[backfillID]
	if !found {
		return 0, false, ErrBackfillNotFound
	}
	activeID, found := activeBackfill(phases)
	return phase, found && activeID == backfillID, nil
}

type Backfill struct {
	ID    uuid.UUID
	Phase Phase
}

func ActiveBackfill(ctx context.Context, bkt objstore.BucketReader) (Backfill, bool, error) {
	phases, err := listPhases(ctx, bkt)
	if err != nil {
		return Backfill{}, false, err
	}
	id, found := activeBackfill(phases)
	return Backfill{ID: id, Phase: phases[id]}, found, nil
}

func activeBackfill(phases map[uuid.UUID]Phase) (uuid.UUID, bool) {
	var active uuid.UUID
	found := false
	for id, phase := range phases {
		if !phase.IsFinal() && (!found || bytes.Compare(id[:], active[:]) < 0) {
			active, found = id, true
		}
	}
	return active, found
}

// listPhases returns the current phase of each backfill that has an upload marker.
// Unless races occur, at most one backfill is in a non-final state.
func listPhases(ctx context.Context, bkt objstore.BucketReader) (map[uuid.UUID]Phase, error) {
	phases := map[uuid.UUID]Phase{}
	hasUploadMarker := map[uuid.UUID]bool{}
	prefix := phasesPathPrefix + objstore.DirDelim
	err := bkt.Iter(ctx, prefix, func(name string) error {
		idName, phaseName, ok := strings.Cut(strings.TrimPrefix(name, prefix), phaseMarkerSeparator)
		if !ok {
			return nil
		}
		phase, ok := parsePhase(phaseName)
		if !ok {
			return nil
		}
		id, err := parseBackfillID(idName)
		if err != nil {
			return nil
		}
		phases[id] = max(phases[id], phase)
		hasUploadMarker[id] = hasUploadMarker[id] || phase == PhaseUpload
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list phase markers: %w", err)
	}
	// Markers accumulate, so the upload marker is always there unless a cleanup has started.
	maps.DeleteFunc(phases, func(id uuid.UUID, _ Phase) bool { return !hasUploadMarker[id] })
	return phases, nil
}

func ReadPhaseMarker(ctx context.Context, bkt objstore.BucketReader, backfillID uuid.UUID, phase Phase) (PhaseMarker, bool, error) {
	r, err := bkt.Get(ctx, PhaseMarkerPath(backfillID, phase))
	if err != nil {
		if bkt.IsObjNotFoundErr(err) {
			return PhaseMarker{}, false, nil
		}
		return PhaseMarker{}, false, fmt.Errorf("failed to read %s marker: %w", phase, err)
	}
	defer r.Close()

	var m PhaseMarker
	if err := json.NewDecoder(r).Decode(&m); err != nil {
		return PhaseMarker{}, false, fmt.Errorf("failed to decode %s marker: %w", phase, err)
	}
	return m, true, nil
}

func CreatePhaseMarker(ctx context.Context, bkt objstore.Bucket, backfillID uuid.UUID, phase Phase, m PhaseMarker) error {
	name := PhaseMarkerPath(backfillID, phase)
	exists, err := bkt.Exists(ctx, name)
	if err != nil {
		return fmt.Errorf("failed to check %s marker: %w", phase, err)
	}
	if exists {
		return nil
	}

	data, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("failed to encode %s marker: %w", phase, err)
	}
	if err := bkt.Upload(ctx, name, bytes.NewReader(data)); err != nil {
		return fmt.Errorf("failed to write %s marker: %w", phase, err)
	}
	return nil
}

func parseBackfillID(s string) (uuid.UUID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return uuid.UUID{}, err
	}
	if id.String() != s || id.Variant() != uuid.RFC4122 || id.Version() != 7 {
		return uuid.UUID{}, fmt.Errorf("%q is not a canonical UUIDv7", s)
	}
	return id, nil
}
