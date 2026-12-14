// SPDX-License-Identifier: AGPL-3.0-only

package scheduler

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/compactor/scheduler/compactorschedulerpb"
)

func TestStaticLanePolicy_LanesForRequest(t *testing.T) {
	for name, tc := range map[string]struct {
		policy      lanePolicy
		lanes       []compactorschedulerpb.Lane
		expected    []lane
		expectedErr string
	}{
		"no lanes requests all lanes": {
			policy:   newSimpleLanePolicy(),
			expected: []lane{planLane, compactionLane},
		},
		"lanes keep the requested order": {
			policy:   newSimpleLanePolicy(),
			lanes:    []compactorschedulerpb.Lane{compactorschedulerpb.LANE_COMPACTION, compactorschedulerpb.LANE_PLAN},
			expected: []lane{compactionLane, planLane},
		},
		"backfill lanes with the backfill policy": {
			policy:   newBackfillLanePolicy(),
			lanes:    []compactorschedulerpb.Lane{compactorschedulerpb.LANE_BACKFILL_WORK, compactorschedulerpb.LANE_BACKFILL_PHASE_PLAN},
			expected: []lane{backfillWorkLane, backfillPhasePlanLane},
		},
		"backfill lane with the simple policy": {
			policy:      newSimpleLanePolicy(),
			lanes:       []compactorschedulerpb.Lane{compactorschedulerpb.LANE_COMPACTION, compactorschedulerpb.LANE_BACKFILL_WORK},
			expectedErr: `unknown lane in lane request: "LANE_BACKFILL_WORK"`,
		},
		"unknown lane": {
			policy:      newBackfillLanePolicy(),
			lanes:       []compactorschedulerpb.Lane{compactorschedulerpb.LANE_UNKNOWN},
			expectedErr: `unknown lane in lane request: "LANE_UNKNOWN"`,
		},
		"duplicate lane": {
			policy:      newSimpleLanePolicy(),
			lanes:       []compactorschedulerpb.Lane{compactorschedulerpb.LANE_PLAN, compactorschedulerpb.LANE_PLAN},
			expectedErr: `duplicate lane in lane request: "LANE_PLAN"`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			req := &compactorschedulerpb.LeaseJobRequest{}
			for _, l := range tc.lanes {
				req.LaneRequests = append(req.LaneRequests, &compactorschedulerpb.LaneRequest{Lane: l})
			}
			lanes, err := tc.policy.LanesForRequest(req)
			if tc.expectedErr != "" {
				require.EqualError(t, err, tc.expectedErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.expected, lanes)
		})
	}
}
