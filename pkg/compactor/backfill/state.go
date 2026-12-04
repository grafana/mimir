// SPDX-License-Identifier: AGPL-3.0-only

package backfill

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/thanos-io/objstore"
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
	phasesPathPrefix = "phases"
	dataPathPrefix   = "data"
)

type PhaseMarker struct {
	At     time.Time `json:"at,omitzero"`
	Reason string    `json:"reason,omitempty"`
}

func PhaseMarkerPath(backfillID uuid.UUID, phase Phase) string {
	return path.Join(backfillID.String(), phasesPathPrefix, phase.String())
}

func DataPrefix(backfillID uuid.UUID) string {
	return path.Join(backfillID.String(), dataPathPrefix)
}

func ListBackfills(ctx context.Context, bkt objstore.BucketReader) ([]uuid.UUID, error) {
	var ids []uuid.UUID
	err := bkt.Iter(ctx, "", func(name string) error {
		dir, ok := strings.CutSuffix(name, objstore.DirDelim)
		if !ok {
			return nil
		}
		if id, err := parseBackfillID(dir); err == nil {
			ids = append(ids, id)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list backfills: %w", err)
	}
	slices.SortFunc(ids, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })
	return ids, nil
}

func CurrentPhase(ctx context.Context, bkt objstore.BucketReader, backfillID uuid.UUID) (phase Phase, found bool, err error) {
	prefix := path.Join(backfillID.String(), phasesPathPrefix) + objstore.DirDelim
	err = bkt.Iter(ctx, prefix, func(name string) error {
		p, ok := parsePhase(strings.TrimPrefix(name, prefix))
		if !ok {
			return nil
		}
		// Markers accumulate, so the upload marker is always there unless a cleanup has started.
		found = found || p == PhaseUpload
		phase = max(phase, p)
		return nil
	})
	if err != nil {
		return 0, false, fmt.Errorf("failed to list phase markers: %w", err)
	}
	return phase, found, nil
}

func ActiveBackfill(ctx context.Context, bkt objstore.BucketReader) (uuid.UUID, bool, error) {
	ids, err := ListBackfills(ctx, bkt)
	if err != nil {
		return uuid.UUID{}, false, err
	}
	for _, id := range ids {
		phase, found, err := CurrentPhase(ctx, bkt, id)
		if err != nil {
			return uuid.UUID{}, false, err
		}
		if found && !phase.IsFinal() {
			return id, true, nil
		}
	}
	return uuid.UUID{}, false, nil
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
