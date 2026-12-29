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
	// The provided loaded map contains blocks which are currently loaded in the store-gateway.
	FilterBlocks(ctx context.Context, userID string, metas map[ulid.ULID]*block.Meta, loaded map[ulid.ULID]struct{}, synced block.GaugeVec) error

	// Owners returns the healthy store-gateways which the blocks of the given tenant are sharded across.
	// It returns an error if this store-gateway is unhealthy in the ring, because in that case it can't
	// tell which blocks it owns.
	Owners(userID string) (ring.ReplicationSet, error)
}

// ShardingLimits is the interface that should be implemented by the limits provider,
// limiting the scope of the limits to the ones required by sharding strategies.
type ShardingLimits interface {
	StoreGatewayTenantShardSize(userID string) int
	StoreGatewayTenantShardSizePerZone(userID string) int
}

// ShuffleShardingStrategy is a shuffle sharding strategy, based on the hash ring formed by store-gateways,
// where each tenant blocks are sharded across a subset of store-gateway instances.
type ShuffleShardingStrategy struct {
	r                  *ring.Ring
	instanceID         string
	instanceAddr       string
	dynamicReplication DynamicReplication
	limits             ShardingLimits
	logger             log.Logger
}

// NewShuffleShardingStrategy makes a new ShuffleShardingStrategy.
func NewShuffleShardingStrategy(r *ring.Ring, instanceID, instanceAddr string, dynamicReplication DynamicReplication, limits ShardingLimits, logger log.Logger) *ShuffleShardingStrategy {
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

		// Include the user only if it belongs to this store-gateway shard.
		if subRing.HasInstance(s.instanceID) {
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

// Owners implements ShardingStrategy.
func (s *ShuffleShardingStrategy) Owners(userID string) (ring.ReplicationSet, error) {
	// Check the health in the full ring, because this store-gateway may not belong to the tenant's shard.
	if set, err := s.r.GetAllHealthy(BlocksOwnerSync); err != nil {
		return ring.ReplicationSet{}, err
	} else if !set.Includes(s.instanceAddr) {
		return ring.ReplicationSet{}, errStoreGatewayUnhealthy
	}

	return GetShuffleShardingSubring(s.r, userID, s.limits).GetAllHealthy(BlocksOwnerSync)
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
		zonesCount := ring.ZonesCount()
		if zonesCount == 0 {
			// ZonesCount() returns 0 only if there are no instances in the ring.
			// In non-zone-aware setups, ZonesCount() returns 1 because the empty
			// zone string is counted as a zone.
			zonesCount = 1
		}
		shardSize = shardSizePerZone * zonesCount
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

type shardingMetadataFilterAdapter struct {
	userID   string
	strategy ShardingStrategy

	// loadedBlocks returns the blocks currently loaded in the store-gateway. We can't use the blocks returned
	// by the previous Filter() instead, because they may not have been loaded if the sync has been interrupted.
	loadedBlocks func() []ulid.ULID

	// Keep track of the owners used by the last Filter(). It's nil if Filter() has never been called.
	lastOwners *ring.ReplicationSet
}

func newShardingMetadataFilterAdapter(userID string, strategy ShardingStrategy, loadedBlocks func() []ulid.ULID) *shardingMetadataFilterAdapter {
	return &shardingMetadataFilterAdapter{
		userID:       userID,
		strategy:     strategy,
		loadedBlocks: loadedBlocks,
	}
}

// Filter implements block.MetadataFilter.
// This function is NOT safe for use by multiple goroutines concurrently.
func (a *shardingMetadataFilterAdapter) Filter(ctx context.Context, metas map[ulid.ULID]*block.Meta, synced block.GaugeVec) error {
	// Read the owners before filtering the blocks, so that a change happening in between is detected by OwnersChanged().
	// We ignore the error because in case of error it returns an empty replication set, which differs from any other.
	owners, _ := a.strategy.Owners(a.userID) // nolint:errcheck
	a.lastOwners = &owners

	loaded := map[ulid.ULID]struct{}{}
	for _, blockID := range a.loadedBlocks() {
		loaded[blockID] = struct{}{}
	}

	return a.strategy.FilterBlocks(ctx, a.userID, metas, loaded, synced)
}

// OwnersChanged returns whether the store-gateways which the tenant's blocks are sharded across have changed
// since the last Filter(), and so the blocks returned by it may not be the ones owned by this store-gateway anymore.
// This function is NOT safe for use by multiple goroutines concurrently.
func (a *shardingMetadataFilterAdapter) OwnersChanged() bool {
	if a.lastOwners == nil {
		return false
	}

	owners, err := a.strategy.Owners(a.userID)

	// If we can't tell the current owners then we go on with the previous ones. We ignore the instances state
	// because blocks don't move to a different owner when it changes.
	return err == nil && ring.HasReplicationSetChangedWithoutState(*a.lastOwners, owners)
}
