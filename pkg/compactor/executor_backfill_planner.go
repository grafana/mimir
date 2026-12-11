// SPDX-License-Identifier: AGPL-3.0-only

package compactor

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/google/uuid"
	"github.com/oklog/ulid/v2"
	"github.com/thanos-io/objstore"

	"github.com/grafana/mimir/pkg/compactor/backfill"
	"github.com/grafana/mimir/pkg/compactor/scheduler/compactorschedulerpb"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
)

const (
	minBackfillValidationDelay = 2*backfill.BlockRequestCheckInterval + time.Minute

	backfillPlanOutcomeClear     = "clear"
	backfillPlanOutcomeUnchanged = "unchanged"
	backfillPlanOutcomePlanned   = "planned"
	backfillPlanPhaseNone        = "none"
)

type backfillStaging struct {
	id        uuid.UUID
	bkt       objstore.Bucket
	validated map[ulid.ULID]struct{}
}

type backfillPhasePlanner struct {
	e              *schedulerExecutor
	c              *MultitenantCompactor
	compactDir     string
	tenant         string
	logger         log.Logger
	bkt            objstore.Bucket
	hasOutstanding bool
}

func (e *schedulerExecutor) executeBackfillPhasePlanningJob(ctx context.Context, c *MultitenantCompactor, compactDir string, spec *compactorschedulerpb.JobSpec) (plannedWork, error) {
	p := &backfillPhasePlanner{
		e:              e,
		c:              c,
		compactDir:     compactDir,
		tenant:         spec.Tenant,
		logger:         log.With(e.logger, "user", spec.Tenant),
		bkt:            backfill.TenantBucket(c.bucketClient, spec.Tenant, c.cfgProvider),
		hasOutstanding: spec.BackfillPhasePlanning.GetHasOutstandingJobs(),
	}

	// TODO: cancel the backfills that lost a race on Start, as BACKFILL_DESIGN.md says.
	active, found, err := backfill.ActiveBackfill(ctx, p.bkt)
	if err != nil {
		return plannedWork{}, err
	}
	if !found {
		c.backfillPhasePlans.WithLabelValues(backfillPlanPhaseNone, backfillPlanOutcomeClear).Inc()
		return clearBackfillPlan(), nil
	}
	return p.planPhase(ctx, active.ID, active.Phase)
}

func (p *backfillPhasePlanner) planPhase(ctx context.Context, backfillID uuid.UUID, phase backfill.Phase) (plan plannedWork, err error) {
	defer func() {
		if err == nil {
			p.c.backfillPhasePlans.WithLabelValues(phase.String(), backfillPlanOutcome(plan.backfill)).Inc()
		}
	}()

	// TODO: the scheduler reports outstanding jobs for all backfills, so jobs left by an ended
	// backfill delay the next one until they abandon. Consider reporting them per backfill.
	if phase == backfill.PhaseUpload || p.hasOutstanding {
		return unchangedBackfillPlan(), nil
	}
	if phase == backfill.PhaseValidate {
		marker, found, err := backfill.ReadPhaseMarker(ctx, p.bkt, backfillID, backfill.PhaseValidate)
		if err != nil {
			return plannedWork{}, err
		}
		if !found {
			return plannedWork{}, fmt.Errorf("validate marker of backfill %s not found", backfillID)
		}
		if time.Since(marker.At) < p.e.cfg.BackfillValidationDelay {
			return unchangedBackfillPlan(), nil
		}
	}

	data := backfill.DataBucket(p.bkt, backfillID)
	markers, err := backfill.ReadBlockMarkers(ctx, p.bkt, backfillID)
	if err != nil {
		return plannedWork{}, err
	}

	switch phase {
	case backfill.PhaseValidate:
		blockIDs, err := listUnvalidatedBackfillBlocks(ctx, data, markers)
		if err != nil {
			return plannedWork{}, err
		}
		if len(blockIDs) > 0 {
			return backfillBlockJobsPlan(compactorschedulerpb.JOB_TYPE_BACKFILL_VALIDATE, backfillID, blockIDs), nil
		}
		if err := p.advance(ctx, backfillID, backfill.PhaseCompact, backfill.PhaseMarker{}); err != nil {
			return plannedWork{}, err
		}
		phase = backfill.PhaseCompact
		fallthrough

	case backfill.PhaseCompact:
		jobs, err := p.e.executePlanningJob(ctx, p.c, p.compactDir, p.tenant, &backfillStaging{id: backfillID, bkt: data, validated: markers.Validated})
		if err != nil {
			return plannedWork{}, err
		}
		if len(jobs) > 0 {
			return plannedWork{jobs: jobs}, nil
		}
		if err := p.advance(ctx, backfillID, backfill.PhaseCopy, backfill.PhaseMarker{}); err != nil {
			return plannedWork{}, err
		}
		phase = backfill.PhaseCopy
		fallthrough

	case backfill.PhaseCopy:
		blockIDs, err := p.listUncopiedBackfillBlocks(ctx, data, markers)
		if err != nil {
			return plannedWork{}, err
		}
		if len(blockIDs) > 0 {
			return backfillBlockJobsPlan(compactorschedulerpb.JOB_TYPE_BACKFILL_COPY, backfillID, blockIDs), nil
		}
		if err := p.advance(ctx, backfillID, backfill.PhaseSucceeded, backfill.PhaseMarker{At: time.Now().UTC()}); err != nil {
			return plannedWork{}, err
		}
		phase = backfill.PhaseSucceeded
		return clearBackfillPlan(), nil

	default:
		return plannedWork{}, fmt.Errorf("unexpected phase %s of active backfill %s", phase, backfillID)
	}
}

func (p *backfillPhasePlanner) advance(ctx context.Context, backfillID uuid.UUID, phase backfill.Phase, marker backfill.PhaseMarker) error {
	if err := backfill.CreatePhaseMarker(ctx, p.bkt, backfillID, phase, marker); err != nil {
		return err
	}
	p.c.backfillTransitions.WithLabelValues(phase.String()).Inc()
	level.Info(p.logger).Log("msg", "backfill phase started", "backfill_id", backfillID, "phase", phase)
	return nil
}

func (p *backfillPhasePlanner) listUncopiedBackfillBlocks(ctx context.Context, data objstore.Bucket, markers backfill.BlockMarkers) ([][]byte, error) {
	synced := newNoopGaugeVec()
	fetcher := newBatchCachingMetaFetcher(data, nil, p.logger, p.tenant, p.c.compactorCfg.MetaSyncConcurrency, 0, "")
	// Unlike compaction planning, this keeps blocks marked for no compaction, because they must be copied too.
	blockIDs, _, err := fetcher.discoverBlocks(ctx, 0, synced)
	if err != nil {
		return nil, err
	}
	blockIDs = filterSliceIfMarked(blockIDs, markers.Copied)
	metas, _, err := fetcher.innerFetchMetas(ctx, blockIDs, false, false, synced, []block.MetadataFilter{validatedSourcesFilter(markers.Validated)})
	if err != nil {
		return nil, err
	}
	return serializeULIDs(slices.SortedFunc(maps.Keys(metas), ulid.ULID.Compare)), nil
}

func listUnvalidatedBackfillBlocks(ctx context.Context, data objstore.Bucket, markers backfill.BlockMarkers) ([][]byte, error) {
	var unvalidated []ulid.ULID
	err := data.Iter(ctx, "", func(name string) error {
		if id, ok := block.IsBlockDir(name); ok {
			if _, validated := markers.Validated[id]; !validated {
				unvalidated = append(unvalidated, id)
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list backfill blocks: %w", err)
	}
	slices.SortFunc(unvalidated, ulid.ULID.Compare)
	return serializeULIDs(unvalidated), nil
}

type validatedSourcesFilter map[ulid.ULID]struct{}

func (f validatedSourcesFilter) Filter(_ context.Context, metas map[ulid.ULID]*block.Meta, _ block.GaugeVec) error {
	for id, meta := range metas {
		sources := meta.Compaction.Sources
		if len(sources) == 0 || slices.ContainsFunc(sources, func(source ulid.ULID) bool {
			_, validated := f[source]
			return !validated
		}) {
			delete(metas, id)
		}
	}
	return nil
}

func serializeULIDs(ids []ulid.ULID) [][]byte {
	serialized := make([][]byte, 0, len(ids))
	for _, id := range ids {
		serialized = append(serialized, id.Bytes())
	}
	return serialized
}

func backfillPlanOutcome(plan *compactorschedulerpb.PlannedBackfillJobs) string {
	switch {
	case plan.GetClear():
		return backfillPlanOutcomeClear
	case plan.GetUnchanged():
		return backfillPlanOutcomeUnchanged
	default:
		return backfillPlanOutcomePlanned
	}
}

func unchangedBackfillPlan() plannedWork {
	return plannedWork{backfill: &compactorschedulerpb.PlannedBackfillJobs{Unchanged: true}}
}

func clearBackfillPlan() plannedWork {
	return plannedWork{backfill: &compactorschedulerpb.PlannedBackfillJobs{Clear: true}}
}

func backfillBlockJobsPlan(jobType compactorschedulerpb.JobType, backfillID uuid.UUID, blockIDs [][]byte) plannedWork {
	return plannedWork{backfill: &compactorschedulerpb.PlannedBackfillJobs{JobType: jobType, BackfillId: backfillID[:], BlockIds: blockIDs}}
}
