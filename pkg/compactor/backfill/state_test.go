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

func TestCurrentPhase(t *testing.T) {
	cases := map[string]struct {
		markers     []string
		expectPhase Phase
		expectFound bool
		expectFinal bool
	}{
		"none":                         {},
		"uploading":                    {markers: []string{"upload"}, expectPhase: PhaseUpload, expectFound: true},
		"copying":                      {markers: []string{"upload", "validate", "compact", "copy"}, expectPhase: PhaseCopy, expectFound: true},
		"canceled while copying":       {markers: []string{"upload", "validate", "compact", "copy", "canceled"}, expectPhase: PhaseCanceled, expectFound: true, expectFinal: true},
		"failed and canceled":          {markers: []string{"upload", "validate", "canceled", "failed"}, expectPhase: PhaseFailed, expectFound: true, expectFinal: true},
		"succeeded, failed, canceled":  {markers: []string{"upload", "canceled", "failed", "succeeded"}, expectPhase: PhaseSucceeded, expectFound: true, expectFinal: true},
		"unknown marker is ignored":    {markers: []string{"upload", "other"}, expectPhase: PhaseUpload, expectFound: true},
		"later markers without upload": {markers: []string{"validate", "canceled"}},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			bkt := objstore.NewInMemBucket()
			id := uuid.Must(uuid.NewV7())
			for _, marker := range tc.markers {
				require.NoError(t, bkt.Upload(t.Context(), path.Join(id.String(), phasesPathPrefix, marker), strings.NewReader("{}")))
			}

			phase, found, err := CurrentPhase(t.Context(), bkt, id)
			require.NoError(t, err)
			assert.Equal(t, tc.expectFound, found)
			if found {
				assert.Equal(t, tc.expectPhase, phase)
				assert.Equal(t, tc.expectFinal, phase.IsFinal())
			}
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
		require.NoError(t, bkt.Upload(t.Context(), path.Join(dir, phasesPathPrefix, PhaseUpload.String()), strings.NewReader("")))
	}
	require.NoError(t, bkt.Upload(t.Context(), older.String()+"-file", strings.NewReader("")))

	ids, err := ListBackfills(t.Context(), bkt)
	require.NoError(t, err)
	assert.Equal(t, []uuid.UUID{older, newer}, ids)
}
