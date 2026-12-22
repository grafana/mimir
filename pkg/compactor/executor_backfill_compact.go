// SPDX-License-Identifier: AGPL-3.0-only

package compactor

import (
	"context"

	"github.com/grafana/mimir/pkg/compactor/scheduler/compactorschedulerpb"
)

func (e *schedulerExecutor) executeBackfillCompactionJob(_ context.Context, _ *MultitenantCompactor, _ string, _ *compactorschedulerpb.JobKey, _ *compactorschedulerpb.JobSpec) (compactorschedulerpb.UpdateType, error) {
	return compactorschedulerpb.UPDATE_TYPE_ABANDON, errBackfillJobNotImplemented
}
