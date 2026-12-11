// SPDX-License-Identifier: AGPL-3.0-only

package backfill

import (
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"

	"github.com/grafana/mimir/pkg/util/validation"
)

func TestCurrentPhase(t *testing.T) {
	cases := map[string]struct {
		olderMarkers []string
		markers      []string
		expectPhase  Phase
		expectActive bool
		expectErr    error
	}{
		"none":                            {expectErr: ErrBackfillNotFound},
		"uploading":                       {markers: []string{"upload"}, expectPhase: PhaseUpload, expectActive: true},
		"copying":                         {markers: []string{"upload", "validate", "compact", "copy"}, expectPhase: PhaseCopy, expectActive: true},
		"canceled while copying":          {markers: []string{"upload", "validate", "compact", "copy", "canceled"}, expectPhase: PhaseCanceled},
		"failed and canceled":             {markers: []string{"upload", "validate", "canceled", "failed"}, expectPhase: PhaseFailed},
		"succeeded, failed, canceled":     {markers: []string{"upload", "canceled", "failed", "succeeded"}, expectPhase: PhaseSucceeded},
		"unknown marker is ignored":       {markers: []string{"upload", "other"}, expectPhase: PhaseUpload, expectActive: true},
		"later markers without upload":    {markers: []string{"validate", "canceled"}, expectErr: ErrBackfillNotFound},
		"superseded by an older backfill": {olderMarkers: []string{"upload"}, markers: []string{"upload"}, expectPhase: PhaseUpload},
		"older backfill has ended":        {olderMarkers: []string{"upload", "canceled"}, markers: []string{"upload"}, expectPhase: PhaseUpload, expectActive: true},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			bkt := objstore.NewInMemBucket()
			olderID := uuid.Must(uuid.NewV7())
			id := uuid.Must(uuid.NewV7())
			for backfillID, markers := range map[uuid.UUID][]string{olderID: tc.olderMarkers, id: tc.markers} {
				for _, marker := range markers {
					require.NoError(t, bkt.Upload(t.Context(), path.Join(phasesPathPrefix, backfillID.String()+phaseMarkerSeparator+marker), strings.NewReader("{}")))
				}
			}

			phase, active, err := CurrentPhase(t.Context(), bkt, id)
			require.ErrorIs(t, err, tc.expectErr)
			assert.Equal(t, tc.expectPhase, phase)
			assert.Equal(t, tc.expectActive, active)
		})
	}
}

func TestActiveBackfill(t *testing.T) {
	bkt := objstore.NewInMemBucket()
	ended := uuid.Must(uuid.NewV7())
	older := uuid.Must(uuid.NewV7())
	newer := uuid.Must(uuid.NewV7())
	withoutUpload := uuid.Must(uuid.NewV7())
	for _, name := range []string{
		path.Join(phasesPathPrefix, ended.String()+".upload"),
		path.Join(phasesPathPrefix, ended.String()+".canceled"),
		path.Join(phasesPathPrefix, newer.String()+".upload"),
		path.Join(phasesPathPrefix, newer.String()+".validate"),
		path.Join(phasesPathPrefix, older.String()+".upload"),
		path.Join(phasesPathPrefix, withoutUpload.String()+".validate"),
		path.Join(phasesPathPrefix, uuid.NewString()+".upload"),
		path.Join(phasesPathPrefix, strings.ReplaceAll(ended.String(), "-", "")+".upload"),
		path.Join(phasesPathPrefix, "{"+ended.String()+"}.upload"),
		path.Join(phasesPathPrefix, "not-a-uuid.upload"),
		path.Join(phasesPathPrefix, ended.String()+".other"),
		path.Join(phasesPathPrefix, ended.String()+".upload", "nested"),
		path.Join(dataPathPrefix, ended.String(), "block", "meta.json"),
	} {
		require.NoError(t, bkt.Upload(t.Context(), name, strings.NewReader("{}")))
	}

	active, found, err := ActiveBackfill(t.Context(), bkt)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, Backfill{ID: older, Phase: PhaseUpload}, active)

	require.NoError(t, bkt.Upload(t.Context(), path.Join(phasesPathPrefix, older.String()+".failed"), strings.NewReader("{}")))
	active, found, err = ActiveBackfill(t.Context(), bkt)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, Backfill{ID: newer, Phase: PhaseValidate}, active)

	require.NoError(t, bkt.Upload(t.Context(), path.Join(phasesPathPrefix, newer.String()+".succeeded"), strings.NewReader("{}")))
	_, found, err = ActiveBackfill(t.Context(), bkt)
	require.NoError(t, err)
	assert.False(t, found)
}

func TestDataBucket(t *testing.T) {
	bkt := objstore.NewInMemBucket()
	backfillID := uuid.Must(uuid.NewV7())
	blockID := ulid.MustNew(1, nil)

	dataBkt := DataBucket(TenantBucket(bkt, "tenant", validation.MockDefaultOverrides()), backfillID)
	require.NoError(t, dataBkt.Upload(t.Context(), BlockValidatedMarkerPath(blockID), strings.NewReader("{}")))

	assert.Equal(t, []string{BucketPrefix + "/tenant/data/" + backfillID.String() + "/markers/" + blockID.String() + "-validated"}, slices.Collect(maps.Keys(bkt.Objects())))
}

func TestReadBlockMarkers(t *testing.T) {
	tenantBkt := objstore.NewInMemBucket()
	backfillID, otherBackfillID := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	bkt := DataBucket(tenantBkt, backfillID)
	validated, copied, other := ulid.MustNew(1, nil), ulid.MustNew(2, nil), ulid.MustNew(3, nil)
	require.NoError(t, DataBucket(tenantBkt, otherBackfillID).Upload(t.Context(), BlockCopiedMarkerPath(validated), strings.NewReader("{}")))
	for _, name := range []string{
		BlockValidatedMarkerPath(validated),
		BlockValidatedMarkerPath(copied),
		BlockCopiedMarkerPath(copied),
		path.Join("markers", other.String()+"-deletion-mark.json"),
		path.Join("markers", "not-a-ulid-validated"),
		path.Join(validated.String(), "meta.json"),
	} {
		require.NoError(t, bkt.Upload(t.Context(), name, strings.NewReader("{}")))
	}

	markers, err := ReadBlockMarkers(t.Context(), tenantBkt, backfillID)
	require.NoError(t, err)
	assert.Equal(t, BlockMarkers{
		Validated: map[ulid.ULID]struct{}{validated: {}, copied: {}},
		Copied:    map[ulid.ULID]struct{}{copied: {}},
	}, markers)
	assert.Equal(t, "markers/"+copied.String()+"-copied", BlockCopiedMarkerPath(copied))
}
