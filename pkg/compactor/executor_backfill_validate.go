// SPDX-License-Identifier: AGPL-3.0-only

package compactor

import (
	"context"

	"github.com/grafana/mimir/pkg/compactor/scheduler/compactorschedulerpb"
)

func (e *schedulerExecutor) executeBackfillValidateJob(_ context.Context, _ *MultitenantCompactor, _ string, spec *compactorschedulerpb.JobSpec) (compactorschedulerpb.UpdateType, error) {
	if _, _, err := parseBackfillBlockJob(spec.BackfillBlock); err != nil {
		return compactorschedulerpb.UPDATE_TYPE_ABANDON, err
	}
	return compactorschedulerpb.UPDATE_TYPE_ABANDON, errBackfillJobNotImplemented
}
