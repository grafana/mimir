// SPDX-License-Identifier: AGPL-3.0-only

package compactor

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/grafana/mimir/pkg/compactor/backfill"
	"github.com/grafana/mimir/pkg/compactor/scheduler/compactorschedulerpb"
)

func TestSchedulerExecutor_SendPlannedJobs_Accepted(t *testing.T) {
	for name, tc := range map[string]struct {
		plannedJobsErr error
		acceptedErr    error
		expectAccepted bool
		expectErr      string
	}{
		"runs after the scheduler accepts the plan": {
			expectAccepted: true,
		},
		"does not run if the scheduler rejects the plan": {
			plannedJobsErr: status.Error(codes.InvalidArgument, "stale plan"),
			expectErr:      "rpc error: code = InvalidArgument desc = stale plan",
		},
		"returns its error": {
			acceptedErr:    errors.New("accepted failed"),
			expectAccepted: true,
			expectErr:      "failed to finish accepted plan: accepted failed",
		},
	} {
		t.Run(name, func(t *testing.T) {
			sent := false
			mock := &mockCompactorSchedulerClient{
				PlannedJobsFunc: func(context.Context, *compactorschedulerpb.PlannedJobsRequest) (*compactorschedulerpb.PlannedJobsResponse, error) {
					sent = true
					if tc.plannedJobsErr != nil {
						return nil, tc.plannedJobsErr
					}
					return &compactorschedulerpb.PlannedJobsResponse{}, nil
				},
			}
			exec := newTestSchedulerExecutor(t, makeTestCompactorConfig(t), mock)

			accepted := false
			plan := plannedWork{
				backfill: &compactorschedulerpb.PlannedBackfillJobs{Unchanged: true},
				accepted: func(context.Context) error {
					require.True(t, sent)
					accepted = true
					return tc.acceptedErr
				},
			}
			err := exec.sendPlannedJobs(t.Context(), &compactorschedulerpb.JobKey{Id: "backfill-plan"}, &compactorschedulerpb.JobSpec{Tenant: "test-tenant"}, plan)
			if tc.expectErr != "" {
				require.EqualError(t, err, tc.expectErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.expectAccepted, accepted)
			require.Equal(t, plan.backfill, mock.GetPlannedRequest().GetBackfill())
		})
	}
}

func TestSchedulerExecutor_UpdateJobStatus(t *testing.T) {
	for jobType, expectRPC := range map[compactorschedulerpb.JobType]string{
		compactorschedulerpb.JOB_TYPE_PLANNING:                "plan",
		compactorschedulerpb.JOB_TYPE_COMPACTION:              "compaction",
		compactorschedulerpb.JOB_TYPE_BACKFILL_PHASE_PLANNING: "plan",
		compactorschedulerpb.JOB_TYPE_BACKFILL_COMPACTION:     "compaction",
		compactorschedulerpb.JOB_TYPE_BACKFILL_VALIDATE:       "backfill",
		compactorschedulerpb.JOB_TYPE_BACKFILL_COPY:           "backfill",
	} {
		t.Run(jobType.String(), func(t *testing.T) {
			var rpc string
			mock := &mockCompactorSchedulerClient{
				UpdatePlanJobFunc: func(context.Context, *compactorschedulerpb.UpdatePlanJobRequest) (*compactorschedulerpb.UpdateJobResponse, error) {
					rpc = "plan"
					return &compactorschedulerpb.UpdateJobResponse{}, nil
				},
				UpdateJobFunc: func(context.Context, *compactorschedulerpb.UpdateCompactionJobRequest) (*compactorschedulerpb.UpdateJobResponse, error) {
					rpc = "compaction"
					return &compactorschedulerpb.UpdateJobResponse{}, nil
				},
				UpdateBackfillJobFunc: func(context.Context, *compactorschedulerpb.UpdateBackfillJobRequest) (*compactorschedulerpb.UpdateJobResponse, error) {
					rpc = "backfill"
					return &compactorschedulerpb.UpdateJobResponse{}, nil
				},
			}
			exec := newTestSchedulerExecutor(t, makeTestCompactorConfig(t), mock)

			err := exec.updateJobStatus(t.Context(), &compactorschedulerpb.JobKey{Id: "job"}, &compactorschedulerpb.JobSpec{Tenant: "test-tenant", JobType: jobType}, compactorschedulerpb.UPDATE_TYPE_IN_PROGRESS)
			require.NoError(t, err)
			require.Equal(t, expectRPC, rpc)
			require.Equal(t, compactorschedulerpb.UPDATE_TYPE_IN_PROGRESS, mock.GetLastUpdate())
		})
	}
}

func TestBackfillDataBucket(t *testing.T) {
	backfillID := uuid.Must(uuid.NewV7())
	bkt := objstore.NewInMemBucket()
	cfgProvider := newMockConfigProvider()
	c := &MultitenantCompactor{bucketClient: bkt, cfgProvider: cfgProvider}

	require.NoError(t, backfillDataBucket(c, "test-tenant", backfillID).Upload(t.Context(), backfill.BlockValidatedMarkerPath(testBlockID1), strings.NewReader("")))
	exists, err := bkt.Exists(t.Context(), "__mimir_cluster/backfill/test-tenant/data/"+backfillID.String()+"/markers/"+testBlockID1.String()+"-validated")
	require.NoError(t, err)
	require.True(t, exists)

	cfgProvider.s3SSETypes = map[string]string{"test-tenant": "invalid"}
	err = backfillDataBucket(c, "test-tenant", backfillID).Upload(t.Context(), backfill.BlockCopiedMarkerPath(testBlockID1), strings.NewReader(""))
	require.ErrorContains(t, err, "unable to customise S3 SSE config for tenant test-tenant")
}
