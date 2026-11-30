// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/grafana/dskit/grpcutil"
	"github.com/grafana/dskit/kv/consul"
	"github.com/grafana/dskit/ring"
	"github.com/grafana/dskit/test"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/compartments"
	"github.com/grafana/mimir/pkg/ingester"
	ingester_client "github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/querier/api"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/storage/ingest"
	"github.com/grafana/mimir/pkg/storage/ingest/kmeta"
	"github.com/grafana/mimir/pkg/util/limiter"
)

func TestDistributor_QueryStream_ShouldSupportIngestStorage(t *testing.T) {
	const tenantID = "user"

	ctx := user.InjectOrgID(context.Background(), tenantID)
	ctx = limiter.ContextWithNewUnlimitedMemoryConsumptionTracker(ctx)
	metrics := limiter.NewSeriesDeduplicatorMetrics(prometheus.NewPedanticRegistry())
	ctx = limiter.ContextWithNewSeriesLabelsDeduplicator(ctx, metrics)
	selectAllSeriesMatcher := mustEqualMatcher("bar", "baz")

	tests := map[string]struct {
		ingesterStateByZone map[string]ingesterZoneState
		// ingesterDataPerZone:
		//   map[zone-a][0] -> ingester-zone-a-0 write request
		//   map[zone-a][1] -> ingester-zone-a-1 write request
		ingesterDataByZone map[string][]*mimirpb.WriteRequest

		preferZone               []string
		minimizeIngesterRequests bool
		shuffleShardSize         int
		matchers                 []*labels.Matcher
		expectedResponse         model.Matrix
		expectedQueriedIngesters int
		expectedErr              error
	}{
		"should query 1 ingester per partition if all ingesters are healthy, ingesters are replicated across 3 zones and requests minimization is enabled": {
			ingesterStateByZone: map[string]ingesterZoneState{
				"zone-a": {numIngesters: 5, happyIngesters: 5},
				"zone-b": {numIngesters: 5, happyIngesters: 5},
				"zone-c": {numIngesters: 5, happyIngesters: 5},
			},
			ingesterDataByZone: map[string][]*mimirpb.WriteRequest{
				"zone-a": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
				"zone-b": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
				"zone-c": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
			},
			preferZone:               []string{"zone-a"},
			minimizeIngesterRequests: true,
			matchers:                 []*labels.Matcher{selectAllSeriesMatcher},
			expectedResponse:         expectedResponse(0, 1, false, "foo0", "foo1", "foo2", "foo3", "foo4"),
			expectedQueriedIngesters: 5, // Requests minimization is enabled.
		},
		"should query all ingesters if all ingesters are healthy, ingesters are replicated across 3 zones and requests minimization is disabled": {
			ingesterStateByZone: map[string]ingesterZoneState{
				"zone-a": {numIngesters: 5, happyIngesters: 5},
				"zone-b": {numIngesters: 5, happyIngesters: 5},
				"zone-c": {numIngesters: 5, happyIngesters: 5},
			},
			ingesterDataByZone: map[string][]*mimirpb.WriteRequest{
				"zone-a": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
				"zone-b": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
				"zone-c": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
			},
			preferZone:               []string{"zone-a"},
			minimizeIngesterRequests: false,
			matchers:                 []*labels.Matcher{selectAllSeriesMatcher},
			expectedResponse:         expectedResponse(0, 1, false, "foo0", "foo1", "foo2", "foo3", "foo4"),
			expectedQueriedIngesters: 15, // Requests minimization is disabled.
		},
		"should query 1 ingester per partition if all ingesters are healthy, ingesters are replicated across 2 zones and requests minimization is enabled": {
			ingesterStateByZone: map[string]ingesterZoneState{
				"zone-a": {numIngesters: 5, happyIngesters: 5},
				"zone-b": {numIngesters: 5, happyIngesters: 5},
			},
			ingesterDataByZone: map[string][]*mimirpb.WriteRequest{
				"zone-a": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
				"zone-b": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
			},
			preferZone:               []string{"zone-a"},
			minimizeIngesterRequests: true,
			matchers:                 []*labels.Matcher{selectAllSeriesMatcher},
			expectedResponse:         expectedResponse(0, 1, false, "foo0", "foo1", "foo2", "foo3", "foo4"),
			expectedQueriedIngesters: 5,
		},
		"should succeed with an empty response if the query label matchers match no series": {
			ingesterStateByZone: map[string]ingesterZoneState{
				"zone-a": {numIngesters: 5, happyIngesters: 5},
				"zone-b": {numIngesters: 5, happyIngesters: 5},
			},
			ingesterDataByZone: map[string][]*mimirpb.WriteRequest{
				"zone-a": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
				"zone-b": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
			},
			preferZone:               []string{"zone-a"},
			minimizeIngesterRequests: true,
			matchers:                 []*labels.Matcher{mustEqualMatcher("not", "found")},
			expectedResponse:         expectedResponse(0, 0, false),
			expectedQueriedIngesters: 5,
		},
		"should fallback to ingesters in the non-preferred zone for partitions owned by unhealthy ingesters in the preferred zone": {
			ingesterStateByZone: map[string]ingesterZoneState{
				"zone-a": {numIngesters: 5, happyIngesters: 3},
				"zone-b": {numIngesters: 5, happyIngesters: 5},
			},
			ingesterDataByZone: map[string][]*mimirpb.WriteRequest{
				"zone-a": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
				},
				"zone-b": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
			},
			preferZone:               []string{"zone-a"},
			minimizeIngesterRequests: true,
			matchers:                 []*labels.Matcher{selectAllSeriesMatcher},
			expectedResponse:         expectedResponse(0, 1, false, "foo0", "foo1", "foo2", "foo3", "foo4"),
			expectedQueriedIngesters: 5 /* zone-a */ + 2, /* the two failed fall back to zone-b */
		},
		"should not fallback to ingesters in the non-preferred zone if all ingesters in the preferred zone are healthy and some ingesters in the non-preferred zone are unhealthy": {
			ingesterStateByZone: map[string]ingesterZoneState{
				"zone-a": {numIngesters: 5, happyIngesters: 5},
				"zone-b": {numIngesters: 5, happyIngesters: 3},
			},
			ingesterDataByZone: map[string][]*mimirpb.WriteRequest{
				"zone-a": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
				"zone-b": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
				},
			},
			preferZone:               []string{"zone-a"},
			minimizeIngesterRequests: true,
			matchers:                 []*labels.Matcher{selectAllSeriesMatcher},
			expectedResponse:         expectedResponse(0, 1, false, "foo0", "foo1", "foo2", "foo3", "foo4"),
			expectedQueriedIngesters: 5, /* zone-a. zone-b isn't queried because of minimization */
		},
		"should fail if all ingesters owning a given partition are unhealthy": {
			ingesterStateByZone: map[string]ingesterZoneState{
				"zone-a": {numIngesters: 5, happyIngesters: 3},
				"zone-b": {numIngesters: 5, happyIngesters: 3},
			},
			ingesterDataByZone: map[string][]*mimirpb.WriteRequest{
				"zone-a": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
				},
				"zone-b": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
				},
			},
			preferZone:               []string{"zone-a"},
			minimizeIngesterRequests: true,
			matchers:                 []*labels.Matcher{selectAllSeriesMatcher},
			expectedResponse:         expectedResponse(0, 0, false),
			expectedQueriedIngesters: 5 /* zone-a */ + 2, /* the two failed fall back to zone-b */
			expectedErr:              errFail,
		},
		"should succeed if there unhealthy ingesters in every zone but unhealthy ingesters own different partitions": {
			ingesterStateByZone: map[string]ingesterZoneState{
				"zone-a": {states: []ingesterState{ingesterStateHappy, ingesterStateHappy, ingesterStateHappy, ingesterStateHappy, ingesterStateFailed}},
				"zone-b": {states: []ingesterState{ingesterStateHappy, ingesterStateHappy, ingesterStateHappy, ingesterStateFailed, ingesterStateHappy}},
			},
			ingesterDataByZone: map[string][]*mimirpb.WriteRequest{
				"zone-a": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					nil,
				},
				"zone-b": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					nil,
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
			},
			preferZone:               []string{"zone-a"},
			minimizeIngesterRequests: true,
			matchers:                 []*labels.Matcher{selectAllSeriesMatcher},
			expectedResponse:         expectedResponse(0, 1, false, "foo0", "foo1", "foo2", "foo3", "foo4"),
			expectedQueriedIngesters: 5 /* zone-a */ + 1, /* fall back one failed request to zone-b */
		},
		"should succeed if all ingesters owning a partition are unhealthy but unhealthy partition is NOT part of the tenant's shard when shuffle sharding is enabled": {
			ingesterStateByZone: map[string]ingesterZoneState{
				"zone-a": {states: []ingesterState{ingesterStateFailed, ingesterStateHappy, ingesterStateHappy, ingesterStateFailed, ingesterStateHappy}},
				"zone-b": {states: []ingesterState{ingesterStateFailed, ingesterStateHappy, ingesterStateHappy, ingesterStateFailed, ingesterStateHappy}},
			},
			ingesterDataByZone: map[string][]*mimirpb.WriteRequest{
				"zone-a": {
					nil,
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					nil,
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
				"zone-b": {
					nil,
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					nil,
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
			},
			shuffleShardSize:         2, // shuffle-sharding chooses partitions 1 and 2 for this tenant
			preferZone:               []string{"zone-a"},
			minimizeIngesterRequests: true,
			matchers:                 []*labels.Matcher{selectAllSeriesMatcher},
			expectedResponse:         expectedResponse(0, 1, false, "foo1", "foo2"),
			expectedQueriedIngesters: 2, /* zone-a only with shuffle-shard of 2 */
		},
		"should succeed if all ingesters owning a partition are LEAVING but LEAVING partition is NOT part of the tenant's shard when shuffle sharding is enabled": {
			ingesterStateByZone: map[string]ingesterZoneState{
				"zone-a": {numIngesters: 5, happyIngesters: 5, ringStates: []ring.InstanceState{ring.LEAVING, ring.ACTIVE, ring.ACTIVE, ring.LEAVING, ring.ACTIVE}},
				"zone-b": {numIngesters: 5, happyIngesters: 5, ringStates: []ring.InstanceState{ring.LEAVING, ring.ACTIVE, ring.ACTIVE, ring.LEAVING, ring.ACTIVE}},
			},
			ingesterDataByZone: map[string][]*mimirpb.WriteRequest{
				"zone-a": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
				"zone-b": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
			},
			shuffleShardSize:         2, // shuffle-sharding chooses partitions 1 and 2 for this tenant
			preferZone:               []string{"zone-a"},
			minimizeIngesterRequests: true,
			matchers:                 []*labels.Matcher{selectAllSeriesMatcher},
			expectedResponse:         expectedResponse(0, 1, false, "foo1", "foo2"),
			expectedQueriedIngesters: 2, /* zone-a only with shuffle-shard of 2 */
		},
		"should fallback to ingesters in the non-preferred zone for partitions owned by LEAVING ingesters in the preferred zone": {
			ingesterStateByZone: map[string]ingesterZoneState{
				"zone-a": {numIngesters: 5, happyIngesters: 5, ringStates: []ring.InstanceState{ring.LEAVING, ring.ACTIVE, ring.ACTIVE, ring.ACTIVE, ring.ACTIVE}},
				"zone-b": {numIngesters: 5, happyIngesters: 5},
			},
			ingesterDataByZone: map[string][]*mimirpb.WriteRequest{
				"zone-a": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
				"zone-b": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
			},
			preferZone:               []string{"zone-a"},
			minimizeIngesterRequests: true,
			matchers:                 []*labels.Matcher{selectAllSeriesMatcher},
			expectedResponse:         expectedResponse(0, 1, false, "foo0", "foo1", "foo2", "foo3", "foo4"),
			expectedQueriedIngesters: 4 /* zone-a ingesters (excluding LEAVING one) */ + 1, /* zone-b ingester as a fallback for the LEAVING one */
		},
		"should fallback to ingesters in the non-preferred zone for partitions owned by JOINING ingesters in the preferred zone": {
			ingesterStateByZone: map[string]ingesterZoneState{
				"zone-a": {numIngesters: 5, happyIngesters: 5, ringStates: []ring.InstanceState{ring.JOINING, ring.ACTIVE, ring.ACTIVE, ring.ACTIVE, ring.ACTIVE}},
				"zone-b": {numIngesters: 5, happyIngesters: 5},
			},
			ingesterDataByZone: map[string][]*mimirpb.WriteRequest{
				"zone-a": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
				"zone-b": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
			},
			preferZone:               []string{"zone-a"},
			minimizeIngesterRequests: true,
			matchers:                 []*labels.Matcher{selectAllSeriesMatcher},
			expectedResponse:         expectedResponse(0, 1, false, "foo0", "foo1", "foo2", "foo3", "foo4"),
			expectedQueriedIngesters: 4 /* zone-a ingesters (excluding JOINING one) */ + 1, /* zone-b ingester as a fallback for the LEAVING one */
		},
		"should fail if all the ingesters owning a partition are in LEAVING state": {
			ingesterStateByZone: map[string]ingesterZoneState{
				"zone-a": {numIngesters: 5, happyIngesters: 5, ringStates: []ring.InstanceState{ring.LEAVING, ring.ACTIVE, ring.ACTIVE, ring.ACTIVE, ring.ACTIVE}},
				"zone-b": {numIngesters: 5, happyIngesters: 5, ringStates: []ring.InstanceState{ring.LEAVING, ring.ACTIVE, ring.ACTIVE, ring.ACTIVE, ring.ACTIVE}},
			},
			ingesterDataByZone: map[string][]*mimirpb.WriteRequest{
				"zone-a": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
				"zone-b": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
			},
			preferZone:               []string{"zone-a"},
			minimizeIngesterRequests: true,
			matchers:                 []*labels.Matcher{selectAllSeriesMatcher},
			expectedErr:              ring.ErrTooManyUnhealthyInstances,
		},
		"should fail if all the ingesters owning a partition are in JOINING state": {
			ingesterStateByZone: map[string]ingesterZoneState{
				"zone-a": {numIngesters: 5, happyIngesters: 5, ringStates: []ring.InstanceState{ring.JOINING, ring.ACTIVE, ring.ACTIVE, ring.ACTIVE, ring.ACTIVE}},
				"zone-b": {numIngesters: 5, happyIngesters: 5, ringStates: []ring.InstanceState{ring.JOINING, ring.ACTIVE, ring.ACTIVE, ring.ACTIVE, ring.ACTIVE}},
			},
			ingesterDataByZone: map[string][]*mimirpb.WriteRequest{
				"zone-a": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
				"zone-b": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
			},
			preferZone:               []string{"zone-a"},
			minimizeIngesterRequests: true,
			matchers:                 []*labels.Matcher{selectAllSeriesMatcher},
			expectedErr:              ring.ErrTooManyUnhealthyInstances,
		},
		"should succeed if there are ingesters in LEAVING state in both zones, but they own different partitions": {
			ingesterStateByZone: map[string]ingesterZoneState{
				"zone-a": {numIngesters: 5, happyIngesters: 5, ringStates: []ring.InstanceState{ring.LEAVING, ring.ACTIVE, ring.LEAVING, ring.ACTIVE, ring.LEAVING}},
				"zone-b": {numIngesters: 5, happyIngesters: 5, ringStates: []ring.InstanceState{ring.ACTIVE, ring.LEAVING, ring.ACTIVE, ring.LEAVING, ring.ACTIVE}},
			},
			ingesterDataByZone: map[string][]*mimirpb.WriteRequest{
				"zone-a": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
				"zone-b": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
			},
			preferZone:               []string{"zone-a"},
			minimizeIngesterRequests: true,
			matchers:                 []*labels.Matcher{selectAllSeriesMatcher},
			expectedResponse:         expectedResponse(0, 1, false, "foo0", "foo1", "foo2", "foo3", "foo4"),
			expectedQueriedIngesters: 2 /* zone-a ingesters (excluding LEAVING one) */ + 3, /* zone-b ingesters as fallback for the LEAVING ones */
		},
		"should succeed if there are ingesters in JOINING state in both zones, but they own different partitions": {
			ingesterStateByZone: map[string]ingesterZoneState{
				"zone-a": {numIngesters: 5, happyIngesters: 5, ringStates: []ring.InstanceState{ring.JOINING, ring.ACTIVE, ring.JOINING, ring.ACTIVE, ring.JOINING}},
				"zone-b": {numIngesters: 5, happyIngesters: 5, ringStates: []ring.InstanceState{ring.ACTIVE, ring.JOINING, ring.ACTIVE, ring.JOINING, ring.ACTIVE}},
			},
			ingesterDataByZone: map[string][]*mimirpb.WriteRequest{
				"zone-a": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
				"zone-b": {
					makeWriteRequest(0, 1, 0, false, false, "foo0"),
					makeWriteRequest(0, 1, 0, false, false, "foo1"),
					makeWriteRequest(0, 1, 0, false, false, "foo2"),
					makeWriteRequest(0, 1, 0, false, false, "foo3"),
					makeWriteRequest(0, 1, 0, false, false, "foo4"),
				},
			},
			preferZone:               []string{"zone-a"},
			minimizeIngesterRequests: true,
			matchers:                 []*labels.Matcher{selectAllSeriesMatcher},
			expectedResponse:         expectedResponse(0, 1, false, "foo0", "foo1", "foo2", "foo3", "foo4"),
			expectedQueriedIngesters: 2 /* zone-a ingesters (excluding JOINING one) */ + 3, /* zone-b ingesters as fallback for the JOINING ones */
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			t.Parallel()

			limits := prepareDefaultLimits()
			limits.IngestionPartitionsTenantShardSize = testData.shuffleShardSize

			cfg := prepConfig{
				numDistributors:      1,
				ingestStorageEnabled: true,
				ingesterStateByZone:  testData.ingesterStateByZone,
				ingesterDataByZone:   testData.ingesterDataByZone,
				ingesterDataTenantID: tenantID,
				queryDelay:           250 * time.Millisecond, // Give some time to start the calls to all ingesters before failures are received.
				replicationFactor:    1,                      // Ingest storage is not expected to use it.
				limits:               limits,
				configure: func(config *Config) {
					config.PreferAvailabilityZones = testData.preferZone
					config.MinimizeIngesterRequests = testData.minimizeIngesterRequests
				},
			}

			distributors, ingesters, distributorRegistries, _ := prepare(t, cfg)
			require.Len(t, distributors, 1)
			require.Len(t, distributorRegistries, 1)

			// Query ingesters.
			queryMetrics := stats.NewQueryMetrics(distributorRegistries[0])
			resp, err := distributors[0].QueryStream(ctx, queryMetrics, 0, 10, testData.matchers...)

			if testData.expectedErr == nil {
				require.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, testData.expectedErr)

				// Assert that downstream gRPC statuses are passed back upstream.
				_, expectedIsGRPC := grpcutil.ErrorToStatus(testData.expectedErr)
				if expectedIsGRPC {
					_, actualIsGRPC := grpcutil.ErrorToStatus(err)
					assert.True(t, actualIsGRPC, fmt.Sprintf("expected error to be a status error, but got: %T", err))
				}
			}

			responseMatrix, err := ingester_client.StreamingSeriesToMatrixForTests(0, 5, resp.StreamingSeries)
			assert.NoError(t, err)
			assert.Equal(t, testData.expectedResponse.String(), responseMatrix.String())

			// Check how many ingesters have been queried.
			// Because we return immediately on failures, it might take some time for all ingester calls to register.
			test.Poll(t, 4*cfg.queryDelay, testData.expectedQueriedIngesters, func() any { return countMockIngestersCalls(ingesters, "QueryStream") })
		})
	}
}

func TestDistributor_QueryStream_InactivePartitionsLookback(t *testing.T) {
	const (
		tenantID       = "user"
		lookbackPeriod = 12 * time.Hour
	)

	selectAllSeriesMatcher := mustEqualMatcher("bar", "baz")

	// The compartmentsEnabled variants put all partitions in a single read compartment, so the topology
	// matches the single-ring case and the per-scenario expectations below hold for both query paths.
	shardingConfigs := map[string]struct {
		shuffleShardingEnabled bool
		tenantShardSize        int
		compartmentsEnabled    bool
	}{
		"shuffle sharding disabled": {
			shuffleShardingEnabled: false,
			tenantShardSize:        0,
		},
		"shuffle sharding enabled with shard size 0": {
			shuffleShardingEnabled: true,
			tenantShardSize:        0,
		},
		"shuffle sharding enabled with shard size > 0": {
			shuffleShardingEnabled: true,
			tenantShardSize:        10, // Larger than partition count, so all partitions are included.
		},
		"compartments enabled": {
			shuffleShardingEnabled: false,
			tenantShardSize:        0,
			compartmentsEnabled:    true,
		},
	}

	scenarios := map[string]struct {
		queryIngestersWithin    time.Duration // Per-tenant -querier.query-ingesters-within. 0 means no additional bound.
		partition3InactiveSince time.Duration // How long ago partition 3 became inactive.
		partition3Healthy       bool          // Whether the ingester owning partition 3 is healthy.
		expectedPartitionIDs    []int         // Expected partition IDs returned by getIngesterReplicationSetsForQuery.
		expectQueryError        bool          // Whether the query should fail.
	}{
		"partition outside lookback with unhealthy ingester": {
			queryIngestersWithin:    13 * time.Hour, // Larger than lookback (12h), so lookback is the binding bound.
			partition3InactiveSince: 24 * time.Hour, // Outside lookback (12h).
			partition3Healthy:       false,
			expectedPartitionIDs:    []int{0, 1, 2}, // Partition 3 excluded due to lookback.
			expectQueryError:        false,          // Query succeeds because partition 3 is not queried.
		},
		"partition outside lookback with healthy ingester": {
			queryIngestersWithin:    13 * time.Hour, // Larger than lookback (12h), so lookback is the binding bound.
			partition3InactiveSince: 24 * time.Hour, // Outside lookback (12h).
			partition3Healthy:       true,
			expectedPartitionIDs:    []int{0, 1, 2}, // Partition 3 excluded due to lookback.
			expectQueryError:        false,          // Query succeeds, partition 3 is not queried anyway.
		},
		"partition within lookback with unhealthy ingester": {
			queryIngestersWithin:    13 * time.Hour, // Larger than lookback (12h), so lookback is the binding bound.
			partition3InactiveSince: 1 * time.Hour,  // Within lookback (12h).
			partition3Healthy:       false,
			expectedPartitionIDs:    []int{0, 1, 2, 3}, // Partition 3 included because within lookback.
			expectQueryError:        true,              // Query fails because partition 3 must be queried but ingester is unhealthy.
		},
		"partition within lookback but outside query-ingesters-within with unhealthy ingester": {
			queryIngestersWithin:    2 * time.Hour, // Smaller than lookback (12h), so it is the binding bound.
			partition3InactiveSince: 6 * time.Hour, // Within lookback (12h) but outside query-ingesters-within (2h).
			partition3Healthy:       false,
			expectedPartitionIDs:    []int{0, 1, 2}, // Partition 3 excluded due to query-ingesters-within.
			expectQueryError:        false,          // Query succeeds because partition 3 is not queried.
		},
		"partition within query-ingesters-within with unhealthy ingester": {
			queryIngestersWithin:    2 * time.Hour, // Smaller than lookback (12h), so it is the binding bound.
			partition3InactiveSince: 1 * time.Hour, // Within query-ingesters-within (2h).
			partition3Healthy:       false,
			expectedPartitionIDs:    []int{0, 1, 2, 3}, // Partition 3 included because within query-ingesters-within.
			expectQueryError:        true,              // Query fails because partition 3 must be queried but ingester is unhealthy.
		},
	}

	for shardingName, shardingCfg := range shardingConfigs {
		for scenarioName, scenario := range scenarios {
			t.Run(fmt.Sprintf("%s, %s", shardingName, scenarioName), func(t *testing.T) {
				t.Parallel()

				ctx := user.InjectOrgID(context.Background(), tenantID)
				ctx = limiter.ContextWithNewUnlimitedMemoryConsumptionTracker(ctx)
				metrics := limiter.NewSeriesDeduplicatorMetrics(prometheus.NewPedanticRegistry())
				ctx = limiter.ContextWithNewSeriesLabelsDeduplicator(ctx, metrics)

				limits := prepareDefaultLimits()
				limits.IngestionPartitionsTenantShardSize = shardingCfg.tenantShardSize
				limits.QueryIngestersWithin = model.Duration(scenario.queryIngestersWithin)

				ingester3State := ingesterStateFailed
				var ingester3Data *mimirpb.WriteRequest
				if scenario.partition3Healthy {
					ingester3State = ingesterStateHappy
					ingester3Data = makeWriteRequest(0, 1, 0, false, false, "foo3")
				}

				// When compartments are enabled, put all 4 partitions in a single read compartment so the
				// topology matches the single-ring case and the same scenarios and expectations apply to
				// both query paths.
				numCompartments := 0
				var compartmentActivePartitions map[int][]int32
				if shardingCfg.compartmentsEnabled {
					numCompartments = 1
					compartmentActivePartitions = map[int][]int32{0: {0, 1, 2, 3}}
				}

				cfg := prepConfig{
					numDistributors:             1,
					ingestStorageEnabled:        true,
					ingestStoragePartitions:     4,
					numCompartments:             numCompartments,
					compartmentActivePartitions: compartmentActivePartitions,
					ingesterStateByZone: map[string]ingesterZoneState{
						"zone-a": {states: []ingesterState{ingesterStateHappy, ingesterStateHappy, ingesterStateHappy, ingester3State}},
					},
					ingesterDataByZone: map[string][]*mimirpb.WriteRequest{
						"zone-a": {
							makeWriteRequest(0, 1, 0, false, false, "foo0"), // Partition 0: active
							makeWriteRequest(0, 1, 0, false, false, "foo1"), // Partition 1: active
							makeWriteRequest(0, 1, 0, false, false, "foo2"), // Partition 2: inactive within lookback
							ingester3Data, // Partition 3: nil if ingester is unhealthy
						},
					},
					ingesterDataTenantID: tenantID,
					replicationFactor:    1,
					limits:               limits,
					configure: func(config *Config) {
						config.ShuffleShardingEnabled = shardingCfg.shuffleShardingEnabled
						config.IngestersLookbackPeriod = lookbackPeriod
						if shardingCfg.compartmentsEnabled {
							config.Compartments.Enabled = true
							config.Compartments.Read.NumCompartments = 1
							config.IngestStorageConfig.KafkaConfig.Topic = compartmentsTestTopicFormat
						}
					},
				}

				distributors, _, distributorRegistries, _ := prepare(t, cfg)
				require.Len(t, distributors, 1)
				d := distributors[0]

				// Wait for the partition ring to discover all 4 partitions.
				test.Poll(t, 5*time.Second, 4, func() interface{} {
					return d.partitionInstanceRings.Get(0).PartitionRing().PartitionsCount()
				})

				// Update partition states:
				// - Partitions 0, 1: Active (already active)
				// - Partition 2: Inactive since 1h (within lookback)
				// - Partition 3: Inactive since scenario.partition3InactiveSince
				now := time.Now()
				partitionsStore := d.cfg.DistributorRing.Common.KVStore.Mock.(*consul.Client).WithCodec(ring.GetPartitionRingCodec())
				ringKey := ingester.PartitionRingKey
				if shardingCfg.compartmentsEnabled {
					ringKey = compartments.WithReadCompartmentSuffix(ingester.PartitionRingKey, 0)
				}
				err := partitionsStore.CAS(ctx, ringKey, func(in interface{}) (interface{}, bool, error) {
					desc := ring.GetOrCreatePartitionRingDesc(in)
					if _, err := desc.UpdatePartitionState(2, ring.PartitionInactive, now.Add(-1*time.Hour)); err != nil {
						return nil, false, err
					}
					if _, err := desc.UpdatePartitionState(3, ring.PartitionInactive, now.Add(-scenario.partition3InactiveSince)); err != nil {
						return nil, false, err
					}
					return desc, true, nil
				})
				require.NoError(t, err)

				// Wait for the partition ring watcher to see the updated states.
				test.Poll(t, 5*time.Second, 2, func() interface{} {
					return d.partitionInstanceRings.Get(0).PartitionRing().ActivePartitionsCount()
				})

				// Verify getIngesterReplicationSetsForQuery returns the expected partitions.
				replicationSets, err := d.getIngesterReplicationSetsForQuery(ctx, nil)
				require.NoError(t, err)

				var actualPartitionIDs []int
				for _, rs := range replicationSets {
					require.NotEmpty(t, rs.Instances, "replication set should have at least one instance")
					partitionID, err := ingest.IngesterPartitionID(rs.Instances[0].Addr)
					require.NoError(t, err)
					actualPartitionIDs = append(actualPartitionIDs, int(partitionID))
				}
				sort.Ints(actualPartitionIDs)
				assert.Equal(t, scenario.expectedPartitionIDs, actualPartitionIDs)

				// Query ingesters.
				queryMetrics := stats.NewQueryMetrics(distributorRegistries[0])
				resp, err := d.QueryStream(ctx, queryMetrics, 0, 10, selectAllSeriesMatcher)

				if scenario.expectQueryError {
					require.Error(t, err)
				} else {
					require.NoError(t, err)

					responseMatrix, err := ingester_client.StreamingSeriesToMatrixForTests(0, 10, resp.StreamingSeries)
					require.NoError(t, err)

					// Build expected response based on which partitions are queried.
					var expectedLabels []string
					for _, partitionID := range scenario.expectedPartitionIDs {
						expectedLabels = append(expectedLabels, fmt.Sprintf("foo%d", partitionID))
					}
					expectedResponseMatrix := expectedResponse(0, 1, false, expectedLabels...)
					assert.Equal(t, expectedResponseMatrix.String(), responseMatrix.String())
				}
			})
		}
	}
}

func countMockIngestersCalls(ingesters []*mockIngester, name string) int {
	count := 0
	for _, i := range ingesters {
		count += i.countCalls(name)
	}
	return count
}

func TestDistributor_getIngesterReplicationSetsForQuery_StrongReadConsistencyUnknownPartitions(t *testing.T) {
	const tenantID = "user"

	tests := map[string]struct {
		level               string // Empty means not set in the context, so the tenant's default is used.
		tenantDefaultStrong bool   // Sets the tenant's default read consistency to strong.
		offsets             api.EncodedOffsets
		expectedErr         error

		disableRejection bool // Disables -ingest-storage.query.reject-unknown-partitions-in-strong-consistency-offsets.
	}{
		"strong consistency, offsets only for known partitions": {
			level:       api.ReadConsistencyStrong,
			offsets:     api.EncodeOffsetsV1(map[int32]int64{0: 10, 1: -1}),
			expectedErr: nil,
		},
		"strong consistency, offsets include a partition unknown to the querier": {
			level:       api.ReadConsistencyStrong,
			offsets:     api.EncodeOffsetsV1(map[int32]int64{0: 10, 1: 20, 2: 30}),
			expectedErr: errUnknownPartitionForStrongReadConsistency,
		},
		"strong consistency, offsets include a partition unknown to the querier, rejection disabled": {
			level:            api.ReadConsistencyStrong,
			offsets:          api.EncodeOffsetsV1(map[int32]int64{0: 10, 1: 20, 2: 30}),
			expectedErr:      nil,
			disableRejection: true,
		},
		"strong consistency, no offsets in the context": {
			level:       api.ReadConsistencyStrong,
			expectedErr: nil,
		},
		"eventual consistency, offsets include a partition unknown to the querier": {
			level:       api.ReadConsistencyEventual,
			offsets:     api.EncodeOffsetsV1(map[int32]int64{0: 10, 1: 20, 2: 30}),
			expectedErr: nil,
		},
		"no level in the context and tenant default is eventual, offsets include an unknown partition": {
			offsets:     api.EncodeOffsetsV1(map[int32]int64{0: 10, 1: 20, 2: 30}),
			expectedErr: nil,
		},
		"no level in the context and tenant default is strong, offsets include an unknown partition": {
			tenantDefaultStrong: true,
			offsets:             api.EncodeOffsetsV1(map[int32]int64{0: 10, 1: 20, 2: 30}),
			expectedErr:         errUnknownPartitionForStrongReadConsistency,
		},
		"no level in the context and tenant default is strong, offsets only for known partitions": {
			tenantDefaultStrong: true,
			offsets:             api.EncodeOffsetsV1(map[int32]int64{0: 10, 1: -1}),
			expectedErr:         nil,
		},
		"eventual consistency in the context overrides tenant default of strong, offsets include an unknown partition": {
			level:               api.ReadConsistencyEventual,
			tenantDefaultStrong: true,
			offsets:             api.EncodeOffsetsV1(map[int32]int64{0: 10, 1: 20, 2: 30}),
			expectedErr:         nil,
		},
	}

	for _, compartmentsEnabled := range []bool{false, true} {
		for testName, testData := range tests {
			t.Run(fmt.Sprintf("compartments enabled: %t, %s", compartmentsEnabled, testName), func(t *testing.T) {
				limits := prepareDefaultLimits()
				if testData.tenantDefaultStrong {
					limits.IngestStorageReadConsistency = api.ReadConsistencyStrong
				}

				cfg := prepConfig{
					numDistributors:         1,
					ingestStorageEnabled:    true,
					ingestStoragePartitions: 2,
					ingesterStateByZone: map[string]ingesterZoneState{
						"zone-a": {states: []ingesterState{ingesterStateHappy, ingesterStateHappy}},
					},
					replicationFactor: 1,
					limits:            limits,
				}
				cfg.configure = func(config *Config) {
					config.IngestStorageConfig.Query.RejectUnknownPartitionsInStrongConsistencyOffsets = !testData.disableRejection
					if compartmentsEnabled {
						config.Compartments.Enabled = true
						config.Compartments.Read.NumCompartments = 1
						config.IngestStorageConfig.KafkaConfig.Topic = compartmentsTestTopicFormat
					}
				}
				if compartmentsEnabled {
					cfg.numCompartments = 1
					cfg.compartmentActivePartitions = map[int][]int32{0: {0, 1}}
				}

				distributors, _, regs, _ := prepare(t, cfg)
				require.Len(t, distributors, 1)
				d := distributors[0]

				test.Poll(t, 5*time.Second, 2, func() any {
					return d.partitionInstanceRings.Get(0).PartitionRing().PartitionsCount()
				})

				ctx := user.InjectOrgID(t.Context(), tenantID)
				if testData.level != "" {
					ctx = api.ContextWithReadConsistencyLevel(ctx, testData.level)
				}
				if testData.offsets != "" {
					ctx = api.ContextWithReadConsistencyEncodedOffsets(ctx, testData.offsets)
				}

				_, err := d.getIngesterReplicationSetsForQuery(ctx, nil)
				expectedRequestsWithUnknownPartitions := 0
				if testData.expectedErr == nil {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, testData.expectedErr)
					expectedRequestsWithUnknownPartitions = 1
				}
				if testData.disableRejection {
					// Requests are still counted when they're not rejected.
					expectedRequestsWithUnknownPartitions = 1
				}

				require.NoError(t, testutil.GatherAndCompare(regs[0], strings.NewReader(fmt.Sprintf(`
					# HELP cortex_distributor_query_strong_read_consistency_unknown_partition_requests_total Total number of strongly consistent requests received with an offset for a partition that the querier has not observed in the partition ring.
					# TYPE cortex_distributor_query_strong_read_consistency_unknown_partition_requests_total counter
					cortex_distributor_query_strong_read_consistency_unknown_partition_requests_total %d
				`, expectedRequestsWithUnknownPartitions)), "cortex_distributor_query_strong_read_consistency_unknown_partition_requests_total"))
			})
		}
	}
}

func TestDistributor_getIngesterReplicationSetsForQuery_StrongReadConsistencyUnknownPartitionsInMultipleCompartments(t *testing.T) {
	const tenantID = "user"

	// Both targeted compartments have unknown partitions in the offsets.
	offsets := api.EncodeOffsetsV2(map[int]kmeta.PartitionsOffsets{
		0: {0: kmeta.NewSingleClusterPartitionOffsets(10), 5: kmeta.NewSingleClusterPartitionOffsets(20)},
		1: {1: kmeta.NewSingleClusterPartitionOffsets(10), 6: kmeta.NewSingleClusterPartitionOffsets(20)},
	})

	for _, rejectionEnabled := range []bool{true, false} {
		t.Run(fmt.Sprintf("rejection enabled: %t", rejectionEnabled), func(t *testing.T) {
			cfg := prepConfig{
				numDistributors:         1,
				ingestStorageEnabled:    true,
				ingestStoragePartitions: 2,
				ingesterStateByZone: map[string]ingesterZoneState{
					"zone-a": {states: []ingesterState{ingesterStateHappy, ingesterStateHappy}},
				},
				replicationFactor:           1,
				limits:                      prepareDefaultLimits(),
				numCompartments:             2,
				compartmentActivePartitions: map[int][]int32{0: {0}, 1: {1}},
			}
			cfg.configure = func(config *Config) {
				config.IngestStorageConfig.Query.RejectUnknownPartitionsInStrongConsistencyOffsets = rejectionEnabled
				config.Compartments.Enabled = true
				config.Compartments.Read.NumCompartments = 2
				config.IngestStorageConfig.KafkaConfig.Topic = compartmentsTestTopicFormat
			}

			distributors, _, regs, _ := prepare(t, cfg)
			require.Len(t, distributors, 1)

			for c := range 2 {
				test.Poll(t, 5*time.Second, 1, func() any {
					return distributors[0].partitionInstanceRings.Get(c).PartitionRing().PartitionsCount()
				})
			}

			ctx := user.InjectOrgID(t.Context(), tenantID)
			ctx = api.ContextWithReadConsistencyLevel(ctx, api.ReadConsistencyStrong)
			ctx = api.ContextWithReadConsistencyEncodedOffsets(ctx, offsets)

			_, err := distributors[0].getIngesterReplicationSetsForQuery(ctx, nil)
			if rejectionEnabled {
				require.ErrorIs(t, err, errUnknownPartitionForStrongReadConsistency)
			} else {
				require.NoError(t, err)
			}

			// The request is counted once, even though two compartments have unknown partitions.
			require.NoError(t, testutil.GatherAndCompare(regs[0], strings.NewReader(`
				# HELP cortex_distributor_query_strong_read_consistency_unknown_partition_requests_total Total number of strongly consistent requests received with an offset for a partition that the querier has not observed in the partition ring.
				# TYPE cortex_distributor_query_strong_read_consistency_unknown_partition_requests_total counter
				cortex_distributor_query_strong_read_consistency_unknown_partition_requests_total 1
			`), "cortex_distributor_query_strong_read_consistency_unknown_partition_requests_total"))
		})
	}
}
