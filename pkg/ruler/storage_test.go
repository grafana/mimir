// SPDX-License-Identifier: AGPL-3.0-only

package ruler

import (
	"context"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/cache"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/rulefmt"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"

	"github.com/grafana/mimir/pkg/ruler/rulespb"
	"github.com/grafana/mimir/pkg/ruler/rulestore/bucketclient"
	"github.com/grafana/mimir/pkg/storage/tsdb/bucketcache"
)

type countingBucket struct {
	objstore.Bucket
	iterations int
}

func (b *countingBucket) Iter(ctx context.Context, dir string, f func(string) error, options ...objstore.IterOption) error {
	b.iterations++
	return b.Bucket.Iter(ctx, dir, f, options...)
}

func TestIsNotTenantsDir(t *testing.T) {
	for _, tc := range []struct {
		name string
		want bool
	}{
		{name: "", want: false},
		{name: bucketclient.RulesPrefix + "/", want: false},
		{name: bucketclient.RulesPrefix + "/tenant/", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, isNotTenantsDir(tc.name))
		})
	}
}

func TestTenantListingBypassesCache(t *testing.T) {
	mockCache := cache.NewInstrumentedMockCache()
	baseBucket := &countingBucket{Bucket: objstore.NewInMemBucket()}
	cacheCfg := bucketcache.NewCachingBucketConfig()
	cacheCfg.CacheIter("iter", mockCache, isNotTenantsDir, time.Hour, bucketcache.SnappyIterCodec{IterCodec: bucketcache.JSONIterCodec{}})
	cacheCfg.CacheGet("rule-group", mockCache, isRuleGroup, 1024*1024, time.Hour, time.Hour, time.Hour)

	cachedBucket, err := bucketcache.NewCachingBucket("ruler", "ruler", baseBucket, cacheCfg, log.NewNopLogger(), prometheus.NewPedanticRegistry())
	require.NoError(t, err)
	store := bucketclient.NewBucketRuleStore(cachedBucket, nil, log.NewNopLogger())

	group := rulespb.ToProto("tenant-1", "namespace", rulefmt.RuleGroup{Name: "group"})
	require.NoError(t, store.SetRuleGroup(t.Context(), group.User, group.Namespace, group))

	stores := mockCache.CountStoreCalls()
	fetches := mockCache.CountFetchCalls()
	users, err := store.ListAllUsers(t.Context())
	require.NoError(t, err)
	require.Equal(t, []string{"tenant-1"}, users)
	require.Equal(t, stores, mockCache.CountStoreCalls())
	require.Equal(t, fetches, mockCache.CountFetchCalls())

	group = rulespb.ToProto("tenant-2", "namespace", rulefmt.RuleGroup{Name: "group"})
	require.NoError(t, store.SetRuleGroup(t.Context(), group.User, group.Namespace, group))

	stores = mockCache.CountStoreCalls()
	fetches = mockCache.CountFetchCalls()
	users, err = store.ListAllUsers(t.Context())
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"tenant-1", "tenant-2"}, users)
	require.Equal(t, stores, mockCache.CountStoreCalls())
	require.Equal(t, fetches, mockCache.CountFetchCalls())

	stores = mockCache.CountStoreCalls()
	fetches = mockCache.CountFetchCalls()
	iterations := baseBucket.iterations
	groups, err := store.ListRuleGroupsForUserAndNamespace(t.Context(), "tenant-1", "")
	require.NoError(t, err)
	require.Equal(t, rulespb.RuleGroupList{{User: "tenant-1", Namespace: "namespace", Name: "group"}}, groups)
	require.Equal(t, stores+1, mockCache.CountStoreCalls())
	require.Equal(t, fetches+1, mockCache.CountFetchCalls())
	require.Equal(t, iterations+1, baseBucket.iterations)

	stores = mockCache.CountStoreCalls()
	fetches = mockCache.CountFetchCalls()
	iterations = baseBucket.iterations
	groups, err = store.ListRuleGroupsForUserAndNamespace(t.Context(), "tenant-1", "")
	require.NoError(t, err)
	require.Equal(t, rulespb.RuleGroupList{{User: "tenant-1", Namespace: "namespace", Name: "group"}}, groups)
	require.Equal(t, stores, mockCache.CountStoreCalls())
	require.Equal(t, fetches+1, mockCache.CountFetchCalls())
	require.Equal(t, iterations, baseBucket.iterations)
}
