// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/storegateway/sharding_strategy.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package storegateway

import (
	"context"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/ring"
	"github.com/oklog/ulid/v2"
	"github.com/pkg/errors"

	mimir_tsdb "github.com/grafana/mimir/pkg/storage/tsdb"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
)

const (
	shardExcludedMeta = "shard-excluded"
)

var (
	errStoreGatewayUnhealthy = errors.New("store-gateway is unhealthy in the ring")
)

type ShardingStrategy interface {
	// FilterUsers whose blocks should be loaded by the store-gateway. Returns the list of user IDs
	// that should be synced by the store-gateway.
	FilterUsers(ctx context.Context, userIDs []string) ([]string, error)

	// FilterBlocks filters metas in-place keeping only blocks that should be loaded by the store-gateway.
	// The provided loaded map contains blocks which have been previously returned by this function and
	// are now loaded or loading in the store-gateway.
	FilterBlocks(ctx context.Context, userID string, metas map[ulid.ULID]*block.Meta, loaded map[ulid.ULID]struct{}, synced block.GaugeVec) error
}

// ShardingLimits is the interface that should be implemented by the limits provider,
// limiting the scope of the limits to the ones required by sharding strategies.
type ShardingLimits interface {
	StoreGatewayTenantShardSize(userID string) int
	StoreGatewayTenantShardSizePerZone(userID string) int
}

// TwoStageShardingLimits is the interface that should be implemented by the limits provider of the store-gateway
// sharding strategy. Queriers only need ShardingLimits, because they only use the primary shard.
type TwoStageShardingLimits interface {
	// Limits used by queries
	ShardingLimits 
	
	// Alternative limits used during shard size changes
	StoreGatewayTenantShardSizeSecondary(userID string) int
	StoreGatewayTenantShardSizePerZoneSecondary(userID string) int
}

// ShuffleShardingStrategy is a shuffle sharding strategy, based on the hash ring formed by store-gateways,
// where each tenant blocks are sharded across a subset of store-gateway instances.
type ShuffleShardingStrategy struct {
	r                  *ring.Ring
	instanceID         string
	instanceAddr       string
	dynamicReplication DynamicReplication
	limits             TwoStageShardingLimits
	logger             log.Logger
}

// NewShuffleShardingStrategy makes a new ShuffleShardingStrategy.
func NewShuffleShardingStrategy(r *ring.Ring, instanceID, instanceAddr string, dynamicReplication DynamicReplication, limits TwoStageShardingLimits, logger log.Logger) *ShuffleShardingStrategy {
	return &ShuffleShardingStrategy{
		r:                  r,
		instanceID:         instanceID,
		instanceAddr:       instanceAddr,
		dynamicReplication: dynamicReplication,
		limits:             limits,
		logger:             logger,
	}
}

// FilterUsers implements ShardingStrategy.
func (s *ShuffleShardingStrategy) FilterUsers(_ context.Context, userIDs []string) ([]string, error) {
	// As a protection, ensure the store-gateway instance is healthy in the ring. It could also be missing
	// in the ring if it was failing to heartbeat the ring and it got remove from another healthy store-gateway
	// instance, because of the auto-forget feature.
	if set, err := s.r.GetAllHealthy(BlocksOwnerSync); err != nil {
		return nil, err
	} else if !set.Includes(s.instanceAddr) {
		return nil, errStoreGatewayUnhealthy
	}

	var filteredIDs []string

	for _, userID := range userIDs {
		subRing := GetShuffleShardingSubring(s.r, userID, s.limits)

		// Include the user only if it belongs to this store-gateway shard, or to its secondary shard.
		if subRing.HasInstance(s.instanceID) {
			filteredIDs = append(filteredIDs, userID)
		} else if secondary := secondaryShuffleShardingSubring(s.r, userID, s.limits); secondary != nil && secondary.HasInstance(s.instanceID) {
			filteredIDs = append(filteredIDs, userID)
		}
	}

	return filteredIDs, nil
}

// FilterBlocks implements ShardingStrategy.
func (s *ShuffleShardingStrategy) FilterBlocks(_ context.Context, userID string, metas map[ulid.ULID]*block.Meta, loaded map[ulid.ULID]struct{}, synced block.GaugeVec) error {
	// As a protection, ensure the store-gateway instance is healthy in the ring. If it's unhealthy because it's failing
	// to heartbeat or get updates from the ring, or even removed from the ring because of the auto-forget feature, then
	// keep the previously loaded blocks.
	if set, err := s.r.GetAllHealthy(BlocksOwnerSync); err != nil || !set.Includes(s.instanceAddr) {
		for blockID := range metas {
			if _, ok := loaded[blockID]; ok {
				level.Warn(s.logger).Log("msg", "store-gateway is unhealthy in the ring but block is kept because was previously loaded", "block", blockID.String(), "err", err)
			} else {
				level.Warn(s.logger).Log("msg", "store-gateway is unhealthy in the ring and block has been excluded because was not previously loaded", "block", blockID.String(), "err", err)

				// Skip the block.
				synced.WithLabelValues(shardExcludedMeta).Inc()
				delete(metas, blockID)
			}
		}

		return nil
	}

	r := GetShuffleShardingSubring(s.r, userID, s.limits)
	secondary := secondaryShuffleShardingSubring(s.r, userID, s.limits)
	bufDescs, bufHosts, bufZones := ring.MakeBuffersForGet()
	bufOption := ring.WithBuffers(bufDescs, bufHosts, bufZones)

	for blockID := range metas {
		ringOpts := []ring.Option{bufOption}
		if eligible, replicationFactor := s.dynamicReplication.EligibleForSync(metas[blockID]); eligible {
			ringOpts = append(ringOpts, ring.WithReplicationFactor(replicationFactor))
		}

		// Check if the block is owned by the store-gateway
		key := mimir_tsdb.HashBlockID(blockID)
		set, err := r.GetWithOptions(key, BlocksOwnerSync, ringOpts...)

		// If an error occurs while checking the ring, we keep the previously loaded blocks.
		if err != nil {
			if _, ok := loaded[blockID]; ok {
				level.Warn(s.logger).Log("msg", "failed to check block owner but block is kept because was previously loaded", "block", blockID, "err", err)
			} else {
				level.Warn(s.logger).Log("msg", "failed to check block owner and block has been excluded because was not previously loaded", "block", blockID, "err", err)

				// Skip the block.
				synced.WithLabelValues(shardExcludedMeta).Inc()
				delete(metas, blockID)
			}

			continue
		}

		// Keep the block if it is owned by the store-gateway.
		if set.Includes(s.instanceAddr) {
			continue
		}

		// Keep the block if it is owned by the store-gateway in the secondary shard, which queriers don't use yet or anymore.
		if secondary != nil {
			secondarySet, err := secondary.GetWithOptions(key, BlocksOwnerSync, ringOpts...)
			if err != nil {
				// Like for the primary shard, if an error occurs while checking the ring, we keep the previously loaded blocks.
				if _, ok := loaded[blockID]; ok {
					level.Warn(s.logger).Log("msg", "failed to check block owner in the secondary shard but block is kept because was previously loaded", "block", blockID, "err", err)
					continue
				}
			} else if secondarySet.Includes(s.instanceAddr) {
				continue
			}
		}

		// The block is not owned by the store-gateway. However, if it's currently loaded
		// we can safely unload it only once at least 1 authoritative owner is available
		// for queries.
		if _, ok := loaded[blockID]; ok {
			// The ring GetWithOptions() method returns an error if there's no available instance.
			if _, err := r.GetWithOptions(key, BlocksOwnerRead, ringOpts...); err != nil {
				// Keep the block.
				continue
			}
		}

		// The block is not owned by the store-gateway and there's at least 1 available
		// authoritative owner available for queries, so we can filter it out (and unload
		// it if it was loaded).
		synced.WithLabelValues(shardExcludedMeta).Inc()
		delete(metas, blockID)
	}

	return nil
}

// GetShuffleShardingSubring returns the subring to be used for a given user. This function
// should be used both by store-gateway and querier in order to guarantee the same logic is used.
func GetShuffleShardingSubring(ring *ring.Ring, userID string, limits ShardingLimits) ring.ReadRing {
	var shardSize int

	// Check per-zone shard size first (takes precedence over the total shard size).
	// When set, the total shard size is computed as per-zone shard size * number of zones.
	// This is useful during zone migrations (e.g., RF 3 -> RF 4) because it ensures the
	// shard size scales with the number of zones, preventing block reshuffling in existing zones.
	if shardSizePerZone := limits.StoreGatewayTenantShardSizePerZone(userID); shardSizePerZone > 0 {
		shardSize = shardSizePerZone * zonesCount(ring)
	} else {
		shardSize = limits.StoreGatewayTenantShardSize(userID)
	}

	// A shard size of 0 means shuffle sharding is disabled for this specific user,
	// so we just return the full ring so that blocks will be sharded across all store-gateways.
	if shardSize <= 0 {
		return ring
	}

	return ring.ShuffleShard(userID, shardSize)
}

// secondaryShuffleShardingSubring returns the subring of the secondary shard of a given user, or nil if the user
// has no secondary shard. Unlike for the primary shard, a size of 0 means there is no secondary shard.
func secondaryShuffleShardingSubring(ring *ring.Ring, userID string, limits TwoStageShardingLimits) ring.ReadRing {
	shardSize := limits.StoreGatewayTenantShardSizeSecondary(userID)
	if shardSizePerZone := limits.StoreGatewayTenantShardSizePerZoneSecondary(userID); shardSizePerZone > 0 {
		shardSize = shardSizePerZone * zonesCount(ring)
	}
	if shardSize <= 0 {
		return nil
	}

	return ring.ShuffleShard(userID, shardSize)
}

func zonesCount(ring *ring.Ring) int {
	// ZonesCount() returns 0 only if there are no instances in the ring.
	// In non-zone-aware setups, ZonesCount() returns 1 because the empty
	// zone string is counted as a zone.
	return max(ring.ZonesCount(), 1)
}

type shardingMetadataFilterAdapter struct {
	userID   string
	strategy ShardingStrategy

	// Keep track of the last blocks returned by the Filter() function.
	lastBlocks map[ulid.ULID]struct{}
}

func NewShardingMetadataFilterAdapter(userID string, strategy ShardingStrategy) block.MetadataFilter {
	return &shardingMetadataFilterAdapter{
		userID:     userID,
		strategy:   strategy,
		lastBlocks: map[ulid.ULID]struct{}{},
	}
}

// Filter implements block.MetadataFilter.
// This function is NOT safe for use by multiple goroutines concurrently.
func (a *shardingMetadataFilterAdapter) Filter(ctx context.Context, metas map[ulid.ULID]*block.Meta, synced block.GaugeVec) error {
	if err := a.strategy.FilterBlocks(ctx, a.userID, metas, a.lastBlocks, synced); err != nil {
		return err
	}

	// Keep track of the last filtered blocks.
	a.lastBlocks = make(map[ulid.ULID]struct{}, len(metas))
	for blockID := range metas {
		a.lastBlocks[blockID] = struct{}{}
	}

	return nil
}
