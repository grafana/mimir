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

const (
	PhaseBackfill  = "backfill"
	PhaseValidate  = "validate"
	PhaseCompact   = "compact"
	PhaseCopy      = "copy"
	PhaseCanceled  = "canceled"
	PhaseFailed    = "failed"
	PhaseSucceeded = "succeeded"
)

const (
	phasesPathPrefix = "phases"
	dataPathPrefix   = "data"
)

type PhaseMarker struct {
	At     time.Time `json:"at,omitzero"`
	Reason string    `json:"reason,omitempty"`
}

type Phases map[string]struct{}

func (p Phases) Current() string {
	for _, phase := range []string{PhaseSucceeded, PhaseFailed, PhaseCanceled, PhaseCopy, PhaseCompact, PhaseValidate, PhaseBackfill} {
		if _, ok := p[phase]; ok {
			return phase
		}
	}
	return ""
}

func (p Phases) Ended() bool {
	switch p.Current() {
	case PhaseCanceled, PhaseFailed, PhaseSucceeded:
		return true
	}
	return false
}

func (p Phases) Started() bool {
	_, ok := p[PhaseBackfill]
	return ok
}

func (p Phases) Active() bool {
	return p.Started() && !p.Ended()
}

func PhaseMarkerPath(backfillID uuid.UUID, phase string) string {
	return path.Join(backfillID.String(), phasesPathPrefix, phase)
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

func ListPhases(ctx context.Context, bkt objstore.BucketReader, backfillID uuid.UUID) (Phases, error) {
	prefix := path.Join(backfillID.String(), phasesPathPrefix) + objstore.DirDelim
	phases := Phases{}
	err := bkt.Iter(ctx, prefix, func(name string) error {
		phases[strings.TrimPrefix(name, prefix)] = struct{}{}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list phase markers: %w", err)
	}
	return phases, nil
}

func ActiveBackfill(ctx context.Context, bkt objstore.BucketReader) (uuid.UUID, bool, error) {
	ids, err := ListBackfills(ctx, bkt)
	if err != nil {
		return uuid.UUID{}, false, err
	}
	for _, id := range ids {
		phases, err := ListPhases(ctx, bkt, id)
		if err != nil {
			return uuid.UUID{}, false, err
		}
		if phases.Active() {
			return id, true, nil
		}
	}
	return uuid.UUID{}, false, nil
}

func ReadPhaseMarker(ctx context.Context, bkt objstore.BucketReader, backfillID uuid.UUID, phase string) (PhaseMarker, bool, error) {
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

func CreatePhaseMarker(ctx context.Context, bkt objstore.Bucket, backfillID uuid.UUID, phase string, m PhaseMarker) error {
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
