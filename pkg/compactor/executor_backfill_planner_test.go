// SPDX-License-Identifier: AGPL-3.0-only

package compactor

import (
	"fmt"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/grafana/dskit/cache"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"

	"github.com/grafana/mimir/pkg/compactor/backfill"
	"github.com/grafana/mimir/pkg/compactor/scheduler/compactorschedulerpb"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
)

func TestSchedulerExecutor_ExecuteBackfillPhasePlanningJob(t *testing.T) {
	const tenant = "test-tenant"
	older := uuid.Must(uuid.NewV7())
	backfillID := uuid.Must(uuid.NewV7())
	blockA, blockB, blockC, blockD, blockE := ulid.MustNew(1, nil), ulid.MustNew(2, nil), ulid.MustNew(3, nil), ulid.MustNew(4, nil), ulid.MustNew(5, nil)
	compacted, partial := ulid.MustNew(6, nil), ulid.MustNew(7, nil)

	type phaseMarkers = map[backfill.Phase]backfill.PhaseMarker
	finished := backfill.PhaseMarker{At: time.Now().Add(-time.Hour)}
	uploading := phaseMarkers{backfill.PhaseUpload: {}}
	finishing := phaseMarkers{backfill.PhaseUpload: {}, backfill.PhaseValidate: {At: time.Now().Add(-time.Minute)}}
	validating := phaseMarkers{backfill.PhaseUpload: {}, backfill.PhaseValidate: finished}
	compacting := phaseMarkers{backfill.PhaseUpload: {}, backfill.PhaseValidate: finished, backfill.PhaseCompact: {}}
	copying := phaseMarkers{backfill.PhaseUpload: {}, backfill.PhaseValidate: finished, backfill.PhaseCompact: {}, backfill.PhaseCopy: {}}
	canceled := phaseMarkers{backfill.PhaseUpload: {}, backfill.PhaseValidate: finished, backfill.PhaseCompact: {}, backfill.PhaseCopy: {}, backfill.PhaseCanceled: {}}

	for name, tc := range map[string]struct {
		phases         map[uuid.UUID]phaseMarkers
		setupStaging   func(t *testing.T, staging objstore.Bucket)
		hasOutstanding bool

		expectPhase       string
		expectBackfill    *compactorschedulerpb.PlannedBackfillJobs
		expectCompactions [][]ulid.ULID
		expectTransitions []backfill.Phase
	}{
		"no backfill": {
			expectPhase:    backfillPlanPhaseNone,
			expectBackfill: &compactorschedulerpb.PlannedBackfillJobs{Clear: true},
		},
		"ended backfill": {
			phases:         map[uuid.UUID]phaseMarkers{backfillID: canceled},
			expectPhase:    backfillPlanPhaseNone,
			expectBackfill: &compactorschedulerpb.PlannedBackfillJobs{Clear: true},
		},
		"upload": {
			phases:         map[uuid.UUID]phaseMarkers{backfillID: uploading},
			expectPhase:    backfill.PhaseUpload.String(),
			expectBackfill: &compactorschedulerpb.PlannedBackfillJobs{Unchanged: true},
		},
		"validate waits for the validation delay": {
			phases: map[uuid.UUID]phaseMarkers{backfillID: finishing},
			setupStaging: func(t *testing.T, staging objstore.Bucket) {
				uploadBlockMeta(t, staging, backfillBlockMeta(blockA))
			},
			expectPhase:    backfill.PhaseValidate.String(),
			expectBackfill: &compactorschedulerpb.PlannedBackfillJobs{Unchanged: true},
		},
		"validate waits for outstanding jobs": {
			phases: map[uuid.UUID]phaseMarkers{backfillID: validating},
			setupStaging: func(t *testing.T, staging objstore.Bucket) {
				uploadBlockMeta(t, staging, backfillBlockMeta(blockA))
				markBackfillBlock(t, staging, backfill.BlockValidatedMarkerPath(blockA))
			},
			hasOutstanding: true,
			expectPhase:    backfill.PhaseValidate.String(),
			expectBackfill: &compactorschedulerpb.PlannedBackfillJobs{Unchanged: true},
		},
		"copy waits for outstanding jobs": {
			phases: map[uuid.UUID]phaseMarkers{backfillID: copying},
			setupStaging: func(t *testing.T, staging objstore.Bucket) {
				uploadBlockMeta(t, staging, backfillBlockMeta(blockA))
				markBackfillBlock(t, staging, backfill.BlockValidatedMarkerPath(blockA))
				markBackfillBlock(t, staging, backfill.BlockCopiedMarkerPath(blockA))
			},
			hasOutstanding: true,
			expectPhase:    backfill.PhaseCopy.String(),
			expectBackfill: &compactorschedulerpb.PlannedBackfillJobs{Unchanged: true},
		},
		"validate plans blocks without validated marker": {
			phases: map[uuid.UUID]phaseMarkers{backfillID: validating},
			setupStaging: func(t *testing.T, staging objstore.Bucket) {
				uploadBlockMeta(t, staging, backfillBlockMeta(blockA))
				uploadBlockMeta(t, staging, backfillBlockMeta(blockB))
				uploadBlockMeta(t, staging, backfillBlockMeta(blockC))
				markBackfillBlock(t, staging, backfill.BlockValidatedMarkerPath(blockB))
			},
			expectPhase: backfill.PhaseValidate.String(),
			expectBackfill: &compactorschedulerpb.PlannedBackfillJobs{
				JobType:    compactorschedulerpb.JOB_TYPE_BACKFILL_VALIDATE,
				BackfillId: backfillID[:],
				BlockIds:   [][]byte{blockA.Bytes(), blockC.Bytes()},
			},
		},
		"validate ignores ended backfills": {
			phases: map[uuid.UUID]phaseMarkers{older: canceled, backfillID: validating},
			setupStaging: func(t *testing.T, staging objstore.Bucket) {
				uploadBlockMeta(t, staging, backfillBlockMeta(blockA))
			},
			expectPhase: backfill.PhaseValidate.String(),
			expectBackfill: &compactorschedulerpb.PlannedBackfillJobs{
				JobType:    compactorschedulerpb.JOB_TYPE_BACKFILL_VALIDATE,
				BackfillId: backfillID[:],
				BlockIds:   [][]byte{blockA.Bytes()},
			},
		},
		"validate moves to compact and plans compaction": {
			phases: map[uuid.UUID]phaseMarkers{backfillID: validating},
			setupStaging: func(t *testing.T, staging objstore.Bucket) {
				uploadBlockMeta(t, staging, backfillBlockMeta(blockA))
				uploadBlockMeta(t, staging, backfillBlockMeta(blockB))
				markBackfillBlock(t, staging, backfill.BlockValidatedMarkerPath(blockA))
				markBackfillBlock(t, staging, backfill.BlockValidatedMarkerPath(blockB))
			},
			expectPhase:       backfill.PhaseCompact.String(),
			expectCompactions: [][]ulid.ULID{{blockA, blockB}},
			expectTransitions: []backfill.Phase{backfill.PhaseCompact},
		},
		"validate moves through all phases without blocks": {
			phases:            map[uuid.UUID]phaseMarkers{backfillID: validating},
			expectPhase:       backfill.PhaseSucceeded.String(),
			expectBackfill:    &compactorschedulerpb.PlannedBackfillJobs{Clear: true},
			expectTransitions: []backfill.Phase{backfill.PhaseCompact, backfill.PhaseCopy, backfill.PhaseSucceeded},
		},
		"compact plans validated blocks only": {
			phases: map[uuid.UUID]phaseMarkers{backfillID: compacting},
			setupStaging: func(t *testing.T, staging objstore.Bucket) {
				uploadBlockMeta(t, staging, backfillBlockMeta(blockA))
				uploadBlockMeta(t, staging, backfillBlockMeta(blockB))
				uploadBlockMeta(t, staging, backfillBlockMeta(blockC))
				markBackfillBlock(t, staging, backfill.BlockValidatedMarkerPath(blockA))
				markBackfillBlock(t, staging, backfill.BlockValidatedMarkerPath(blockB))
			},
			expectPhase:       backfill.PhaseCompact.String(),
			expectCompactions: [][]ulid.ULID{{blockA, blockB}},
		},
		"compact plans again the sources of a compaction that did not finish": {
			phases: map[uuid.UUID]phaseMarkers{backfillID: compacting},
			setupStaging: func(t *testing.T, staging objstore.Bucket) {
				uploadBlockMeta(t, staging, backfillBlockMeta(blockA))
				uploadBlockMeta(t, staging, backfillBlockMeta(blockB))
				markBackfillBlock(t, staging, backfill.BlockValidatedMarkerPath(blockA))
				markBackfillBlock(t, staging, backfill.BlockValidatedMarkerPath(blockB))
				require.NoError(t, staging.Upload(t.Context(), path.Join(partial.String(), block.IndexFilename), strings.NewReader("")))
			},
			expectPhase:       backfill.PhaseCompact.String(),
			expectCompactions: [][]ulid.ULID{{blockA, blockB}},
		},
		"compact moves to copy and plans copy": {
			phases: map[uuid.UUID]phaseMarkers{backfillID: compacting},
			setupStaging: func(t *testing.T, staging objstore.Bucket) {
				uploadBlockMeta(t, staging, backfillBlockMeta(blockA))
				uploadBlockMeta(t, staging, backfillBlockMeta(blockB))
				markBackfillBlock(t, staging, backfill.BlockValidatedMarkerPath(blockA))
				markBackfillBlock(t, staging, backfill.BlockValidatedMarkerPath(blockB))
				uploadBlockMeta(t, staging, backfillBlockMeta(compacted, blockA, blockB))
			},
			expectPhase: backfill.PhaseCopy.String(),
			expectBackfill: &compactorschedulerpb.PlannedBackfillJobs{
				JobType:    compactorschedulerpb.JOB_TYPE_BACKFILL_COPY,
				BackfillId: backfillID[:],
				BlockIds:   [][]byte{compacted.Bytes()},
			},
			expectTransitions: []backfill.Phase{backfill.PhaseCopy},
		},
		"copy plans complete validated blocks without copied marker": {
			phases: map[uuid.UUID]phaseMarkers{backfillID: copying},
			setupStaging: func(t *testing.T, staging objstore.Bucket) {
				for _, id := range []ulid.ULID{blockA, blockB, blockC, blockD} {
					markBackfillBlock(t, staging, backfill.BlockValidatedMarkerPath(id))
				}
				uploadBlockMeta(t, staging, backfillBlockMeta(blockA))
				uploadDeletionMark(t, staging, blockA)
				uploadBlockMeta(t, staging, backfillBlockMeta(blockB))
				uploadDeletionMark(t, staging, blockB)
				uploadBlockMeta(t, staging, backfillBlockMeta(compacted, blockA, blockB))
				uploadBlockMeta(t, staging, backfillBlockMeta(blockC))
				markBackfillBlock(t, staging, backfill.BlockCopiedMarkerPath(blockC))
				uploadBlockMeta(t, staging, backfillBlockMeta(blockD))
				uploadNoCompactMark(t, staging, blockD)
				uploadBlockMeta(t, staging, backfillBlockMeta(blockE))
				require.NoError(t, staging.Upload(t.Context(), path.Join(partial.String(), block.IndexFilename), strings.NewReader("")))
			},
			expectPhase: backfill.PhaseCopy.String(),
			expectBackfill: &compactorschedulerpb.PlannedBackfillJobs{
				JobType:    compactorschedulerpb.JOB_TYPE_BACKFILL_COPY,
				BackfillId: backfillID[:],
				BlockIds:   [][]byte{blockD.Bytes(), compacted.Bytes()},
			},
		},
		"copy moves to succeeded": {
			phases: map[uuid.UUID]phaseMarkers{backfillID: copying},
			setupStaging: func(t *testing.T, staging objstore.Bucket) {
				uploadBlockMeta(t, staging, backfillBlockMeta(blockA))
				markBackfillBlock(t, staging, backfill.BlockValidatedMarkerPath(blockA))
				markBackfillBlock(t, staging, backfill.BlockCopiedMarkerPath(blockA))
			},
			expectPhase:       backfill.PhaseSucceeded.String(),
			expectBackfill:    &compactorschedulerpb.PlannedBackfillJobs{Clear: true},
			expectTransitions: []backfill.Phase{backfill.PhaseSucceeded},
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := makeTestCompactorConfig(t)
			exec := newTestSchedulerExecutor(t, cfg, &mockCompactorSchedulerClient{})
			metadataCache := cache.NewInstrumentedMockCache()
			exec.metadataCache = metadataCache
			c := prepareCompactorForExecutorTest(t, cfg, block.BucketWithGlobalMarkers(objstore.NewInMemBucket()), newMockConfigProvider())
			c.blocksPlanner = NewSplitAndMergePlanner(cfg.BlockRanges.ToMilliseconds())

			phasesBkt := backfill.TenantBucket(c.bucketClient, tenant, c.cfgProvider)
			for id, markers := range tc.phases {
				for phase, marker := range markers {
					require.NoError(t, backfill.CreatePhaseMarker(t.Context(), phasesBkt, id, phase, marker))
				}
			}
			if tc.setupStaging != nil {
				tc.setupStaging(t, backfill.DataBucket(phasesBkt, backfillID))
			}

			plan, err := exec.executeBackfillPhasePlanningJob(t.Context(), c, t.TempDir(), &compactorschedulerpb.JobSpec{
				Tenant:                tenant,
				JobType:               compactorschedulerpb.JOB_TYPE_BACKFILL_PHASE_PLANNING,
				BackfillPhasePlanning: &compactorschedulerpb.BackfillPhasePlanningJob{HasOutstandingJobs: tc.hasOutstanding},
			})
			require.NoError(t, err)

			require.Equal(t, tc.expectBackfill, plan.backfill)
			compactions := make([][]ulid.ULID, 0, len(plan.jobs))
			for _, job := range plan.jobs {
				require.Equal(t, backfillID[:], job.Job.BackfillId)
				blockIDs := make([]ulid.ULID, len(job.Job.BlockIds))
				for i, id := range job.Job.BlockIds {
					require.NoError(t, blockIDs[i].UnmarshalBinary(id))
				}
				slices.SortFunc(blockIDs, ulid.ULID.Compare)
				compactions = append(compactions, blockIDs)
			}
			require.ElementsMatch(t, tc.expectCompactions, compactions)

			for _, phase := range []backfill.Phase{backfill.PhaseCompact, backfill.PhaseCopy, backfill.PhaseSucceeded} {
				_, had := tc.phases[backfillID][phase]
				_, found, err := backfill.ReadPhaseMarker(t.Context(), phasesBkt, backfillID, phase)
				require.NoError(t, err)
				require.Equal(t, had || slices.Contains(tc.expectTransitions, phase), found, phase.String())
			}

			require.Zero(t, metadataCache.CountFetchCalls())
			require.Zero(t, metadataCache.CountStoreCalls())
			require.NoError(t, testutil.GatherAndCompare(c.registerer.(prometheus.Gatherer), strings.NewReader(expectedBackfillPlannerMetrics(tc.expectPhase, tc.expectBackfill, tc.expectTransitions)),
				"cortex_compactor_backfill_phase_plans_total", "cortex_compactor_backfill_phase_transitions_total"))
		})
	}
}

func backfillBlockMeta(id ulid.ULID, sources ...ulid.ULID) *block.Meta {
	meta := blockMeta(id.String(), 1574776800000, 1574784000000, nil)
	if len(sources) > 0 {
		meta.Compaction.Level = 2
		meta.Compaction.Sources = sources
	}
	return meta
}

func markBackfillBlock(t *testing.T, staging objstore.Bucket, name string) {
	t.Helper()
	require.NoError(t, staging.Upload(t.Context(), name, strings.NewReader("{}")))
}

func expectedBackfillPlannerMetrics(phase string, plan *compactorschedulerpb.PlannedBackfillJobs, transitions []backfill.Phase) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, `
# HELP cortex_compactor_backfill_phase_plans_total Total number of backfill phase plans, by the phase of the planned backfill and the outcome of the plan.
# TYPE cortex_compactor_backfill_phase_plans_total counter
cortex_compactor_backfill_phase_plans_total{outcome=%q,phase=%q} 1
`, backfillPlanOutcome(plan), phase)
	if len(transitions) > 0 {
		sb.WriteString(`# HELP cortex_compactor_backfill_phase_transitions_total Total number of backfill phase markers written by backfill phase plan jobs, by the phase they start.
# TYPE cortex_compactor_backfill_phase_transitions_total counter
`)
		for _, phase := range transitions {
			fmt.Fprintf(&sb, "cortex_compactor_backfill_phase_transitions_total{phase=%q} 1\n", phase)
		}
	}
	return sb.String()
}
