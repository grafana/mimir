// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"bytes"
	"context"
	"io"
	"sync"
	"testing"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ingester_client "github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/util/limiter"
)

// An ingester's answer to a lookup by reference merges by the series' labels' hashes, and makes the ingester a source
// of the values its versions refer to, once its answer is complete. An ingester of an older build answers by labels
// whatever the request asked: its first batch says so, which marks the lookup inline, and its series are left out.
func TestReadNativeResources_ByReference(t *testing.T) {
	version := func(minTime, maxTime int64, identity, description byte) ingester_client.NativeResourceVersion {
		return ingester_client.NativeResourceVersion{MinTimeMs: minTime, MaxTimeMs: maxTime, Identity: testValueHash(identity), Description: testValueHash(description)}
	}
	merge := newNativeLookupMerge[ingester_client.NativeResourceVersion]()
	merge.unsorted = true
	sources := newNativeValueSources()
	a, b, old := &fakeValuesClient{}, &fakeValuesClient{}, &fakeValuesClient{}

	// Two ingesters of a partition answer about series 1, the one behind without its latest change; b also about
	// series 2, in a second batch.
	require.NoError(t, readNativeResources(t.Context(), &fakeResourcesStream{msgs: []*ingester_client.NativeResourcesResponse{
		{ByReference: true, CoverageStartMs: 1_000, Series: []ingester_client.NativeResourcesSeries{{LabelsHash: 1, LabelsHashWithoutName: 11, Versions: []ingester_client.NativeResourceVersion{version(1_000, 1_500, 'i', 'x')}}}},
	}}, a, merge, sources, true))
	require.NoError(t, readNativeResources(t.Context(), &fakeResourcesStream{msgs: []*ingester_client.NativeResourcesResponse{
		{ByReference: true, CoverageStartMs: 1_000, Series: []ingester_client.NativeResourcesSeries{{LabelsHash: 1, LabelsHashWithoutName: 11, Versions: []ingester_client.NativeResourceVersion{version(1_000, 1_999, 'i', 'x'), version(2_000, 3_000, 'i', 'y')}}}},
		{Series: []ingester_client.NativeResourcesSeries{{LabelsHash: 2, LabelsHashWithoutName: 22, Versions: []ingester_client.NativeResourceVersion{version(1_000, 3_000, 'j', 'z')}}}},
	}}, b, merge, sources, true))
	require.False(t, merge.isInline())

	merged, _, _ := merge.result(0, ingester_client.MergeNativeResourceVersions)
	got := map[uint64][]ingester_client.NativeResourceVersion{}
	for _, s := range merged {
		require.Equal(t, s.labelsHash*11, s.labelsHashWithoutName, "the hash without the name stays with its series")
		got[s.labelsHash] = s.versions
	}
	require.Equal(t, map[uint64][]ingester_client.NativeResourceVersion{
		1: {version(1_000, 1_999, 'i', 'x'), version(2_000, 3_000, 'i', 'y')},
		2: {version(1_000, 3_000, 'j', 'z')},
	}, got)
	require.Equal(t, []ingester_client.IngesterClient{a, b}, sources.clients[testValueKey(false, testValueHash('x'))], "both answered with x")
	require.Equal(t, []ingester_client.IngesterClient{b}, sources.clients[testValueKey(false, testValueHash('y'))])
	require.Equal(t, []ingester_client.IngesterClient{b}, sources.clients[testValueKey(true, testValueHash('j'))])

	require.NoError(t, readNativeResources(t.Context(), &fakeResourcesStream{msgs: []*ingester_client.NativeResourcesResponse{
		{CoverageStartMs: 1_000, Series: []ingester_client.NativeResourcesSeries{{Versions: []ingester_client.NativeResourceVersion{{MinTimeMs: 1_000, MaxTimeMs: 3_000}}}}},
	}}, old, merge, sources, true))
	require.True(t, merge.isInline())
	merged, _, _ = merge.result(0, ingester_client.MergeNativeResourceVersions)
	require.Len(t, merged, 2, "the inline answer's series are left out")
}

// A fetch asks each value of the first ingester that answered with it, and of the next when that one no longer holds
// it, or its request fails, as an ingester of an older build without the RPC does. A value none of them holds is left
// out, and so is one an ingester answers without being asked. Its responses count against the query's memory and its
// stats, and the release gives the memory back.
func TestNativeValueSources_Fetch(t *testing.T) {
	hash := testValueHash
	a := &fakeValuesClient{held: map[nativeValueKey][]byte{
		testValueKey(true, hash(1)):  []byte("identity 1"),
		testValueKey(false, hash(9)): []byte("unasked"),
	}, answersUnasked: true}
	b := &fakeValuesClient{held: map[nativeValueKey][]byte{
		testValueKey(true, hash(1)):  []byte("identity 1 again"),
		testValueKey(false, hash(2)): []byte("description 2"),
		testValueKey(false, hash(3)): []byte("description 3"),
	}}
	old := &fakeValuesClient{err: status.Error(codes.Unimplemented, "unknown method NativeResourceValues")}
	sources := newNativeValueSources()
	sources.add(a, keysOf(testValueKey(true, hash(1)), testValueKey(false, hash(3)), testValueKey(false, hash(4))))
	sources.add(b, keysOf(testValueKey(true, hash(1)), testValueKey(false, hash(2)), testValueKey(false, hash(3))))
	sources.add(old, keysOf(testValueKey(false, hash(5))))
	sources.close()

	queryStats, ctx := stats.ContextWithEmptyStats(t.Context())
	tracker := limiter.NewMemoryConsumptionTracker(ctx, 0, prometheus.NewCounter(prometheus.CounterOpts{Name: "rejections"}), "")
	counted := &countedBytes{}
	values, err := sources.fetch(ctx, log.NewNopLogger(), [][]byte{hash(1)}, [][]byte{hash(2), hash(3), hash(4), hash(5)}, tracker, counted)
	require.NoError(t, err)
	require.Equal(t, map[string][]byte{string(hash(1)): []byte("identity 1")}, values.Identities, "from the first source")
	require.Equal(t, map[string][]byte{
		string(hash(2)): []byte("description 2"),
		// a no longer holds description 3, so b answers it.
		string(hash(3)): []byte("description 3"),
	}, values.Descriptions, "neither 4, which its only source no longer holds, nor 5, whose source fails, nor the unasked 9")
	require.Equal(t, 1, b.requestsFor(testValueKey(false, hash(3))), "asked of b after a")
	require.Equal(t, 0, b.requestsFor(testValueKey(true, hash(1))), "not asked of b, since a answered it")

	require.Equal(t, uint64(4), queryStats.LoadNativeLookupValuesFetched(), "a's two, b's two")
	require.NotZero(t, queryStats.LoadNativeLookupValueBytesFetched())
	require.Equal(t, queryStats.LoadNativeLookupValueBytesFetched(), tracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.NativeLookupResponses))
	counted.release(tracker)
	require.Zero(t, tracker.CurrentEstimatedMemoryConsumptionBytes())
}

// testValueHash is a value's 16-byte hash of b's.
func testValueHash(b byte) []byte { return bytes.Repeat([]byte{b}, 16) }

func testValueKey(identity bool, hash []byte) nativeValueKey {
	key, ok := nativeValueKeyOf(identity, hash)
	if !ok {
		panic("not a value's hash")
	}
	return key
}

func keysOf(keys ...nativeValueKey) map[nativeValueKey]struct{} {
	out := make(map[nativeValueKey]struct{}, len(keys))
	for _, k := range keys {
		out[k] = struct{}{}
	}
	return out
}

// fakeValuesClient is an ingester's client of NativeResourceValues, which answers the values it holds, and with
// answersUnasked, every one it holds whether asked or not.
type fakeValuesClient struct {
	ingester_client.IngesterClient
	held           map[nativeValueKey][]byte
	answersUnasked bool
	err            error

	mtx   sync.Mutex
	asked map[nativeValueKey]int
}

func (c *fakeValuesClient) NativeResourceValues(_ context.Context, req *ingester_client.NativeResourceValuesRequest, _ ...grpc.CallOption) (ingester_client.Ingester_NativeResourceValuesClient, error) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if c.asked == nil {
		c.asked = map[nativeValueKey]int{}
	}
	// The values this request asks for; c.asked counts every request's, for the test.
	thisRequest := map[nativeValueKey]struct{}{}
	for _, h := range req.Identities {
		c.asked[testValueKey(true, h)]++
		thisRequest[testValueKey(true, h)] = struct{}{}
	}
	for _, h := range req.Descriptions {
		c.asked[testValueKey(false, h)]++
		thisRequest[testValueKey(false, h)] = struct{}{}
	}
	if c.err != nil {
		return nil, c.err
	}
	resp := &ingester_client.NativeResourceValuesResponse{}
	for key, encoded := range c.held {
		if _, asked := thisRequest[key]; !asked && !c.answersUnasked {
			continue
		}
		v := ingester_client.NativeResourceValue{Hash: bytes.Clone(key[1:]), Encoded: encoded}
		if key[0] == 'i' {
			resp.Identities = append(resp.Identities, v)
		} else {
			resp.Descriptions = append(resp.Descriptions, v)
		}
	}
	return &fakeValuesStream{msgs: []*ingester_client.NativeResourceValuesResponse{resp}}, nil
}

func (c *fakeValuesClient) requestsFor(key nativeValueKey) int {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	return c.asked[key]
}

type fakeValuesStream struct {
	grpc.ClientStream
	msgs []*ingester_client.NativeResourceValuesResponse
}

func (s *fakeValuesStream) Recv() (*ingester_client.NativeResourceValuesResponse, error) {
	if len(s.msgs) == 0 {
		return nil, io.EOF
	}
	msg := s.msgs[0]
	s.msgs = s.msgs[1:]
	return msg, nil
}

func (s *fakeValuesStream) CloseSend() error { return nil }

type fakeResourcesStream struct {
	grpc.ClientStream
	msgs []*ingester_client.NativeResourcesResponse
}

func (s *fakeResourcesStream) Recv() (*ingester_client.NativeResourcesResponse, error) {
	if len(s.msgs) == 0 {
		return nil, io.EOF
	}
	msg := s.msgs[0]
	s.msgs = s.msgs[1:]
	return msg, nil
}

func (s *fakeResourcesStream) CloseSend() error { return nil }
