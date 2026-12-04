// SPDX-License-Identifier: AGPL-3.0-only

package querier

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/kv/consul"
	"github.com/grafana/dskit/ring"
	"github.com/grafana/dskit/ring/client"
	"github.com/grafana/dskit/services"
	"github.com/grafana/dskit/test"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/compartments"
	mimir_tsdb "github.com/grafana/mimir/pkg/storage/tsdb"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
	"github.com/grafana/mimir/pkg/storage/tsdb/bucketindex"
	"github.com/grafana/mimir/pkg/storegateway"
	"github.com/grafana/mimir/pkg/util/extprom"
	"github.com/grafana/mimir/pkg/util/spanlogger"
)

// allStoreGatewaysShardSize is a secondary shard size which includes all the store-gateways, because it's greater
// than their number.
const allStoreGatewaysShardSize = 1000

func TestBlocksStoreQuerier_ChangingTheTenantShardSize(t *testing.T) {
	tests := map[string]struct {
		fromShardSize int
		toShardSize   int
	}{
		"shard size increased":      {fromShardSize: 3, toShardSize: 6},
		"shard size decreased":      {fromShardSize: 6, toShardSize: 3},
		"shuffle sharding disabled": {fromShardSize: 3, toShardSize: 0},
		"shuffle sharding enabled":  {fromShardSize: 0, toShardSize: 3},
	}

	for name, testData := range tests {
		t.Run(name, func(t *testing.T) {
			t.Run("changing the primary shard size makes queries fail until the new owners sync", func(t *testing.T) {
				env := newShardSizeChangeEnv(t, testData.fromShardSize)

				env.syncStoreGateways(t, env.allStoreGateways())
				require.NoError(t, env.query(t))

				env.storeGatewayLimits.storeGatewayTenantShardSize = testData.toShardSize
				env.querierLimits.storeGatewayTenantShardSize = testData.toShardSize

				var consistencyErr *storeConsistencyCheckFailedErr
				require.ErrorAs(t, env.query(t), &consistencyErr)
				require.NotEmpty(t, consistencyErr.remainingBlocks)

				env.syncStoreGateways(t, env.allStoreGateways())
				require.NoError(t, env.query(t))
			})

			t.Run("changing the primary shard size through the secondary one never fails queries", func(t *testing.T) {
				env := newShardSizeChangeEnv(t, testData.fromShardSize)

				env.syncStoreGateways(t, env.allStoreGateways())
				require.NoError(t, env.query(t))
				previousOwners := env.storeGatewaysWithBlocks()

				// 1. Add the new shard size as the secondary one. Queriers keep using the primary shard.
				env.storeGatewayLimits.storeGatewayTenantShardSizeSecondary = secondaryShardSize(testData.toShardSize)
				require.NoError(t, env.query(t))

				// 2. Wait for the store-gateways to sync. They load the blocks of the new shard, and keep the blocks of the
				// previous one.
				env.syncStoreGateways(t, env.allStoreGateways())
				require.NoError(t, env.query(t))
				env.assertLoaded(t, testData.toShardSize, false)
				for _, addr := range previousOwners {
					assert.NotEmpty(t, env.storeGateways[addr].loaded, "previous owner %s should keep its blocks", addr)
				}

				// 3. Swap the primary and the secondary shard sizes. Store-gateways own the same blocks as before.
				env.storeGatewayLimits.storeGatewayTenantShardSize = testData.toShardSize
				env.storeGatewayLimits.storeGatewayTenantShardSizeSecondary = secondaryShardSize(testData.fromShardSize)

				// 4. Queriers pick up the new limits at different times. Both the ones which did and the ones which didn't
				// can read all the blocks, without any store-gateway syncing in between.
				require.NoError(t, env.query(t))
				env.querierLimits.storeGatewayTenantShardSize = testData.toShardSize
				require.NoError(t, env.query(t))
				require.Len(t, env.lastQueryAttempts, 1)

				// 5. Remove the secondary shard size. Store-gateways only drop the blocks they don't own anymore.
				env.storeGatewayLimits.storeGatewayTenantShardSizeSecondary = 0
				env.syncStoreGateways(t, env.allStoreGateways())
				require.NoError(t, env.query(t))
				require.Len(t, env.lastQueryAttempts, 1)
				env.assertLoaded(t, testData.toShardSize, true)
			})
		})
	}
}

// secondaryShardSize returns the secondary shard size to use for a primary shard size, where 0 means all the store-gateways.
func secondaryShardSize(primary int) int {
	if primary == 0 {
		return allStoreGatewaysShardSize
	}
	return primary
}

// shardSizeChangeLimits are the tenant limits as seen by either the store-gateways or the queriers.
type shardSizeChangeLimits struct {
	blocksStoreLimitsMock

	storeGatewayTenantShardSizeSecondary        int
	storeGatewayTenantShardSizePerZoneSecondary int
}

func (l *shardSizeChangeLimits) StoreGatewayTenantShardSizeSecondary(_ string) int {
	return l.storeGatewayTenantShardSizeSecondary
}

func (l *shardSizeChangeLimits) StoreGatewayTenantShardSizePerZoneSecondary(_ string) int {
	return l.storeGatewayTenantShardSizePerZoneSecondary
}

// shardSizeChangeEnv is a querier and a set of simulated store-gateways sharing the same ring.
type shardSizeChangeEnv struct {
	userID   string
	blockIDs []ulid.ULID

	ring          *ring.Ring
	storeGateways map[string]*simulatedStoreGateway
	querier       *blocksStoreQuerier
	stores        *blocksStoreReplicationSet
	finder        *blocksFinderMock

	// Store-gateways and queriers don't pick up limits changes at the same time.
	storeGatewayLimits *shardSizeChangeLimits
	querierLimits      *shardSizeChangeLimits

	// lastQueryAttempts records, for each query to store-gateways of the last request, the store-gateway each block was sent to.
	lastQueryAttempts []map[ulid.ULID]string
}

// simulatedStoreGateway keeps track of the blocks a store-gateway has loaded, using the store-gateway sharding strategy.
type simulatedStoreGateway struct {
	id       string
	addr     string
	strategy *storegateway.ShuffleShardingStrategy
	loaded   map[ulid.ULID]struct{}
}

func newShardSizeChangeEnv(t *testing.T, shardSize int) *shardSizeChangeEnv {
	t.Helper()

	const (
		numZones          = 3
		instancesPerZone  = 4
		replicationFactor = 3
		numBlocks         = 100
	)

	ctx := t.Context()
	logger := log.NewNopLogger()
	env := &shardSizeChangeEnv{
		userID:             "user-1",
		storeGateways:      map[string]*simulatedStoreGateway{},
		storeGatewayLimits: &shardSizeChangeLimits{blocksStoreLimitsMock: blocksStoreLimitsMock{storeGatewayTenantShardSize: shardSize}},
		querierLimits:      &shardSizeChangeLimits{blocksStoreLimitsMock: blocksStoreLimitsMock{storeGatewayTenantShardSize: shardSize}},
	}
	for i := 0; i < numBlocks; i++ {
		env.blockIDs = append(env.blockIDs, ulid.MustNew(uint64(i+1), nil))
	}

	ringStore, closer := consul.NewInMemoryClient(ring.GetCodec(), logger, nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	// Use a fixed seed for the tokens, so that the blocks ownership is the same on every run.
	tokenGenerator := ring.NewRandomTokenGeneratorWithSeed(1)
	registeredAt := time.Now().Add(-time.Hour)
	var takenTokens []uint32

	require.NoError(t, ringStore.CAS(ctx, "test", func(interface{}) (interface{}, bool, error) {
		d := ring.NewDesc()
		for z := 0; z < numZones; z++ {
			for i := 0; i < instancesPerZone; i++ {
				id := fmt.Sprintf("store-gateway-zone-%d-%d", z, i)
				addr := fmt.Sprintf("127.0.%d.%d", z, i)
				tokens := tokenGenerator.GenerateTokens(128, takenTokens)
				takenTokens = append(takenTokens, tokens...)

				d.AddIngester(id, addr, fmt.Sprintf("zone-%d", z), tokens, ring.ACTIVE, registeredAt, false, time.Time{}, nil)
				env.storeGateways[addr] = &simulatedStoreGateway{id: id, addr: addr, loaded: map[ulid.ULID]struct{}{}}
			}
		}
		return d, true, nil
	}))

	ringCfg := ring.Config{}
	flagext.DefaultValues(&ringCfg)
	ringCfg.ReplicationFactor = replicationFactor
	ringCfg.ZoneAwarenessEnabled = true

	var err error
	env.ring, err = ring.NewWithStoreClientAndStrategy(ringCfg, "test", "test", ringStore, ring.NewIgnoreUnhealthyInstancesReplicationStrategy(), nil, logger)
	require.NoError(t, err)

	dynamicReplication := storegateway.NewNopDynamicReplication(replicationFactor)
	for _, g := range env.storeGateways {
		g.strategy = storegateway.NewShuffleShardingStrategy(env.ring, g.id, g.addr, dynamicReplication, env.storeGatewayLimits, logger)
	}

	reg := prometheus.NewPedanticRegistry()
	pool := newStoreGatewayClientPool(client.NewRingServiceDiscovery(env.ring), StoreGatewayClientConfig{}, logger, reg)
	env.stores, err = newBlocksStoreReplicationSet(env.ring, pool, randomLoadBalancing, dynamicReplication, nil, env.querierLimits)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(ctx, env.stores))
	t.Cleanup(func() {
		// The clients are cached by the pool and never connect, so they're closed once at the end of the test.
		for _, addr := range pool.RegisteredAddresses() {
			pool.RemoveClientFor(addr)
		}
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), env.stores))
	})

	test.Poll(t, time.Second, numZones*instancesPerZone, func() interface{} {
		all, err := env.ring.GetAllHealthy(storegateway.BlocksRead)
		if err != nil {
			return 0
		}
		return len(all.Instances)
	})

	minT := time.Now().Add(-5 * time.Hour)
	maxT := minT.Add(2 * time.Hour)
	knownBlocks := make(bucketindex.Blocks, 0, len(env.blockIDs))
	for _, blockID := range env.blockIDs {
		knownBlocks = append(knownBlocks, newBlock(blockID, minT, maxT))
	}

	env.finder = &blocksFinderMock{}
	env.finder.On("GetBlocks", mock.Anything, env.userID, mock.Anything, mock.Anything).Return(knownBlocks, &bucketindex.Metadata{}, nil)

	env.querier = &blocksStoreQuerier{
		minT:               minT.UnixMilli(),
		maxT:               maxT.UnixMilli(),
		dynamicReplication: dynamicReplication,
		consistency:        NewBlocksConsistency(0, reg),
		logger:             logger,
		metrics:            newBlocksStoreQueryableMetrics(compartments.Config{}, reg),
		limits:             env.querierLimits,
	}

	return env
}

// query runs a query through the querier consistency check, where each store-gateway returns the blocks it has loaded.
func (e *shardSizeChangeEnv) query(t *testing.T) error {
	t.Helper()

	e.lastQueryAttempts = nil
	queryF := func(_ context.Context, clients map[BlocksStoreClient][][]ulid.ULID, _, _ int64, _ *bucketindex.Metadata) ([]ulid.ULID, error) {
		var queried []ulid.ULID
		attempt := map[ulid.ULID]string{}
		e.lastQueryAttempts = append(e.lastQueryAttempts, attempt)
		for c, partitions := range clients {
			g, ok := e.storeGateways[c.RemoteAddress()]
			require.True(t, ok, "unexpected store-gateway %s", c.RemoteAddress())

			for _, partition := range partitions {
				for _, blockID := range partition {
					attempt[blockID] = c.RemoteAddress()
					if _, loaded := g.loaded[blockID]; loaded {
						queried = append(queried, blockID)
					}
				}
			}
		}
		return queried, nil
	}

	spanLog, ctx := spanlogger.New(t.Context(), log.NewNopLogger(), tracer, "test")
	_, err := e.querier.queryWithConsistencyCheck(ctx, spanLog, e.finder, e.stores, e.querier.minT, e.querier.maxT, e.userID, nil, queryF)
	return err
}

func (e *shardSizeChangeEnv) allStoreGateways() []string {
	addrs := make([]string, 0, len(e.storeGateways))
	for addr := range e.storeGateways {
		addrs = append(addrs, addr)
	}
	return addrs
}

func (e *shardSizeChangeEnv) storeGatewaysWithBlocks() []string {
	var addrs []string
	for addr, g := range e.storeGateways {
		if len(g.loaded) > 0 {
			addrs = append(addrs, addr)
		}
	}
	return addrs
}

func (e *shardSizeChangeEnv) syncStoreGateways(t *testing.T, addrs []string) {
	t.Helper()

	for _, addr := range addrs {
		g := e.storeGateways[addr]

		users, err := g.strategy.FilterUsers(t.Context(), []string{e.userID})
		require.NoError(t, err)

		if len(users) == 0 {
			g.loaded = map[ulid.ULID]struct{}{}
			continue
		}

		metas := make(map[ulid.ULID]*block.Meta, len(e.blockIDs))
		for _, blockID := range e.blockIDs {
			metas[blockID] = &block.Meta{BlockMeta: tsdb.BlockMeta{ULID: blockID}}
		}

		synced := extprom.NewTxGaugeVec(nil, prometheus.GaugeOpts{}, []string{"state"})
		require.NoError(t, g.strategy.FilterBlocks(t.Context(), e.userID, metas, g.loaded, synced))

		g.loaded = make(map[ulid.ULID]struct{}, len(metas))
		for blockID := range metas {
			g.loaded[blockID] = struct{}{}
		}
	}
}

// assertLoaded asserts that store-gateways loaded the blocks they own in the shard with the input size. If exact is
// true, it also asserts that they loaded nothing else.
func (e *shardSizeChangeEnv) assertLoaded(t *testing.T, shardSize int, exact bool) {
	t.Helper()

	limits := &blocksStoreLimitsMock{storeGatewayTenantShardSize: shardSize}
	shard := storegateway.GetShuffleShardingSubring(e.ring, e.userID, limits)

	owned := map[string]map[ulid.ULID]struct{}{}
	for _, blockID := range e.blockIDs {
		set, err := shard.GetWithOptions(mimir_tsdb.HashBlockID(blockID), storegateway.BlocksOwnerSync)
		require.NoError(t, err)

		for _, addr := range set.GetAddresses() {
			if owned[addr] == nil {
				owned[addr] = map[ulid.ULID]struct{}{}
			}
			owned[addr][blockID] = struct{}{}
			assert.Contains(t, e.storeGateways[addr].loaded, blockID, "block %s should be loaded by its owner %s", blockID, addr)
		}
	}

	if exact {
		for addr, g := range e.storeGateways {
			assert.Equal(t, len(owned[addr]), len(g.loaded), "store-gateway %s should only have loaded the blocks it owns", addr)
		}
	}
}
