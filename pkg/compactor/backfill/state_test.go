// SPDX-License-Identifier: AGPL-3.0-only

package backfill

import (
	"path"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"
)

func TestPhases(t *testing.T) {
	cases := map[string]struct {
		phases        []string
		expectCurrent string
		expectEnded   bool
		expectActive  bool
	}{
		"none":                          {},
		"uploading":                     {phases: []string{PhaseBackfill}, expectCurrent: PhaseBackfill, expectActive: true},
		"copying":                       {phases: []string{PhaseBackfill, PhaseValidate, PhaseCompact, PhaseCopy}, expectCurrent: PhaseCopy, expectActive: true},
		"canceled while copying":        {phases: []string{PhaseBackfill, PhaseValidate, PhaseCompact, PhaseCopy, PhaseCanceled}, expectCurrent: PhaseCanceled, expectEnded: true},
		"failed and canceled":           {phases: []string{PhaseBackfill, PhaseValidate, PhaseCanceled, PhaseFailed}, expectCurrent: PhaseFailed, expectEnded: true},
		"succeeded, failed, canceled":   {phases: []string{PhaseBackfill, PhaseCanceled, PhaseFailed, PhaseSucceeded}, expectCurrent: PhaseSucceeded, expectEnded: true},
		"end marker without backfill":   {phases: []string{PhaseCanceled}, expectCurrent: PhaseCanceled, expectEnded: true},
		"validate without backfill":     {phases: []string{PhaseValidate}, expectCurrent: PhaseValidate},
		"unknown marker is not counted": {phases: []string{"other"}},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			phases := Phases{}
			for _, phase := range tc.phases {
				phases[phase] = struct{}{}
			}
			assert.Equal(t, tc.expectCurrent, phases.Current())
			assert.Equal(t, tc.expectEnded, phases.Ended())
			assert.Equal(t, tc.expectActive, phases.Active())
		})
	}
}

func TestListBackfills(t *testing.T) {
	bkt := objstore.NewInMemBucket()
	older := uuid.Must(uuid.NewV7())
	newer := uuid.Must(uuid.NewV7())
	for _, dir := range []string{
		newer.String(),
		older.String(),
		uuid.NewString(),
		strings.ReplaceAll(older.String(), "-", ""),
		"{" + newer.String() + "}",
		"not-a-uuid",
	} {
		require.NoError(t, bkt.Upload(t.Context(), path.Join(dir, phasesPathPrefix, PhaseBackfill), strings.NewReader("")))
	}
	require.NoError(t, bkt.Upload(t.Context(), older.String()+"-file", strings.NewReader("")))

	ids, err := ListBackfills(t.Context(), bkt)
	require.NoError(t, err)
	assert.Equal(t, []uuid.UUID{older, newer}, ids)
}
