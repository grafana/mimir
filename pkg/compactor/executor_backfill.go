// SPDX-License-Identifier: AGPL-3.0-only

package compactor

import (
	"context"
	"errors"

	"github.com/grafana/mimir/pkg/compactor/scheduler/compactorschedulerpb"
)

var errBackfillJobNotImplemented = errors.New("backfill job is not implemented")

func (e *schedulerExecutor) executeBackfillPhasePlanningJob(_ context.Context, _ *MultitenantCompactor, _ string, _ *compactorschedulerpb.JobSpec) (plannedWork, error) {
	return plannedWork{backfill: &compactorschedulerpb.PlannedBackfillJobs{Unchanged: true}}, nil
}

func (e *schedulerExecutor) executeBackfillValidateJob(_ context.Context, _ *MultitenantCompactor, _ string, _ *compactorschedulerpb.JobKey, _ *compactorschedulerpb.JobSpec) (compactorschedulerpb.UpdateType, error) {
	return compactorschedulerpb.UPDATE_TYPE_ABANDON, errBackfillJobNotImplemented
}

func (e *schedulerExecutor) executeBackfillCopyJob(_ context.Context, _ *MultitenantCompactor, _ string, _ *compactorschedulerpb.JobKey, _ *compactorschedulerpb.JobSpec) (compactorschedulerpb.UpdateType, error) {
	return compactorschedulerpb.UPDATE_TYPE_ABANDON, errBackfillJobNotImplemented
}

func (e *schedulerExecutor) executeBackfillCompactionJob(_ context.Context, _ *MultitenantCompactor, _ string, _ *compactorschedulerpb.JobKey, _ *compactorschedulerpb.JobSpec) (compactorschedulerpb.UpdateType, error) {
	return compactorschedulerpb.UPDATE_TYPE_ABANDON, errBackfillJobNotImplemented
}
