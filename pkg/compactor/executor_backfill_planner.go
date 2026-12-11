// SPDX-License-Identifier: AGPL-3.0-only

package compactor

import (
	"context"

	"github.com/grafana/mimir/pkg/compactor/scheduler/compactorschedulerpb"
)

func (e *schedulerExecutor) executeBackfillPhasePlanningJob(_ context.Context, _ *MultitenantCompactor, _ string, _ *compactorschedulerpb.JobSpec) (plannedWork, error) {
	return plannedWork{backfill: &compactorschedulerpb.PlannedBackfillJobs{Unchanged: true}}, nil
}
