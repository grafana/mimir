// SPDX-License-Identifier: AGPL-3.0-only

package tree

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	ingesterNode                = "ingester"
	storeGatewayNode            = "store-gateway"
	ingesterAndStoreGatewayNode = "ingester-and-store-gateway"
	unknownNode                 = "unknown"
)

func newConsumerWorkerPreferredNodeAlgoForTest() QueuingAlgorithm {
	return NewConsumerWorkerPreferredNodeAlgo([]string{ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode, unknownNode})
}

// An ingester request completes fast.
// While the store-gateways are slow, a store-gateway request keeps its consumer-worker for many seconds.
// A consumer-worker that prefers the ingester node must keep dequeuing from it while ingester requests wait.
// Its preferred node must not change when the ingester node empties and gets a new request.
func TestConsumerWorkerPreferredNodeAlgo_IngesterWorkerStaysOnIngesterNode(t *testing.T) {
	tree, err := NewTree(newConsumerWorkerPreferredNodeAlgoForTest())
	require.NoError(t, err)

	require.NoError(t, tree.EnqueueBackByPath(QueuePath{ingesterNode}, "ing-1"))
	for _, obj := range []string{"sg-1", "sg-2", "sg-3"} {
		require.NoError(t, tree.EnqueueBackByPath(QueuePath{storeGatewayNode}, obj))
	}

	// Worker 0 prefers the ingester node.
	path, obj := tree.Dequeue(&DequeueArgs{WorkerID: 0})
	require.Equal(t, QueuePath{ingesterNode}, path)
	require.Equal(t, "ing-1", obj)

	// The tree keeps the empty ingester node.
	// The next ingester request goes into it.
	require.NoError(t, tree.EnqueueBackByPath(QueuePath{ingesterNode}, "ing-2"))

	path, obj = tree.Dequeue(&DequeueArgs{WorkerID: 0})
	require.Equal(t, QueuePath{ingesterNode}, path, "worker 0 dequeued %v while an ingester request waits", obj)
	require.Equal(t, "ing-2", obj)

	// Worker 1 prefers the store-gateway node.
	path, obj = tree.Dequeue(&DequeueArgs{WorkerID: 1})
	require.Equal(t, QueuePath{storeGatewayNode}, path)
	require.Equal(t, "sg-1", obj)
}

// A consumer-worker whose preferred node does not exist walks over the other nodes.
// The walk starts at the entry after the preferred one, and does not depend on the dequeues of other workers.
func TestConsumerWorkerPreferredNodeAlgo_WalkStartsAfterPreferredNode(t *testing.T) {
	tree, err := NewTree(newConsumerWorkerPreferredNodeAlgoForTest())
	require.NoError(t, err)

	for _, obj := range []string{"ing-1", "ing-2"} {
		require.NoError(t, tree.EnqueueBackByPath(QueuePath{ingesterNode}, obj))
	}
	for _, obj := range []string{"sg-1", "sg-2"} {
		require.NoError(t, tree.EnqueueBackByPath(QueuePath{storeGatewayNode}, obj))
	}

	// Workers 2 and 3 prefer the ingester-and-store-gateway node and the unknown node.
	// Neither node exists, so 2 other nodes exist.
	for i, tc := range []struct {
		workerID     int
		expectedPath QueuePath
	}{
		{workerID: 2, expectedPath: QueuePath{ingesterNode}},
		{workerID: 2, expectedPath: QueuePath{ingesterNode}},
		{workerID: 3, expectedPath: QueuePath{storeGatewayNode}},
		{workerID: 3, expectedPath: QueuePath{storeGatewayNode}},
	} {
		path, _ := tree.Dequeue(&DequeueArgs{WorkerID: tc.workerID})
		require.Equal(t, tc.expectedPath, path, "dequeue %d", i)
	}

	// Worker 7 has the preferred node of worker 3, and the same walk: ingester first.
	require.NoError(t, tree.EnqueueBackByPath(QueuePath{ingesterNode}, "ing-3"))
	require.NoError(t, tree.EnqueueBackByPath(QueuePath{storeGatewayNode}, "sg-3"))
	path, obj := tree.Dequeue(&DequeueArgs{WorkerID: 7})
	require.Equal(t, QueuePath{ingesterNode}, path)
	require.Equal(t, "ing-3", obj)
}

// skipNodeAlgo is a RoundRobinState that dequeues nothing from the children of one node.
// It acts like a tenant algorithm that has no tenant for the consumer.
type skipNodeAlgo struct {
	RoundRobinState
	skip string
}

func (a *skipNodeAlgo) dequeueSelectNode(node *Node) *Node {
	if node.Name() == a.skip {
		return nil
	}
	return a.RoundRobinState.dequeueSelectNode(node)
}

// A consumer-worker whose preferred node has nothing to dequeue for it walks to the other nodes.
func TestConsumerWorkerPreferredNodeAlgo_WalkAfterPreferredNodeHasNothing(t *testing.T) {
	tree, err := NewTree(newConsumerWorkerPreferredNodeAlgoForTest(), &skipNodeAlgo{skip: ingesterNode})
	require.NoError(t, err)

	require.NoError(t, tree.EnqueueBackByPath(QueuePath{ingesterNode, "tenant-1"}, "ing-1"))
	require.NoError(t, tree.EnqueueBackByPath(QueuePath{storeGatewayNode, "tenant-1"}, "sg-1"))

	// Worker 0 prefers the ingester node, which has nothing to dequeue for it.
	path, obj := tree.Dequeue(&DequeueArgs{WorkerID: 0})
	require.Equal(t, QueuePath{storeGatewayNode, "tenant-1"}, path)
	require.Equal(t, "sg-1", obj)
}

// visitAlgo records the name of each node that it selects from, and dequeues nothing.
type visitAlgo struct {
	RoundRobinState
	visits []string
}

func (a *visitAlgo) dequeueSelectNode(node *Node) *Node {
	a.visits = append(a.visits, node.Name())
	return nil
}

// The dequeue order is the preferred node, if it exists, then the walk.
// The walk takes the entries of nodeOrder after the preferred one, with wrap.
// Workers with the same preferred node walk in the same order. The walk skips the nodes that do not exist.
func TestConsumerWorkerPreferredNodeAlgo_DequeueOrder(t *testing.T) {
	strongNodeOrder := []string{ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode, "strong-read-consistency", unknownNode}
	for _, tc := range []struct {
		// nodeOrder is the node order of the algorithm. Without it, the test uses the 4-entry node order.
		nodeOrder []string
		nodes     []string
		workerID  int
		expected  []string
	}{
		{nodes: []string{ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode, unknownNode}, workerID: 0, expected: []string{ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode, unknownNode}},
		{nodes: []string{ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode, unknownNode}, workerID: 1, expected: []string{storeGatewayNode, ingesterAndStoreGatewayNode, unknownNode, ingesterNode}},
		{nodes: []string{ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode, unknownNode}, workerID: 2, expected: []string{ingesterAndStoreGatewayNode, unknownNode, ingesterNode, storeGatewayNode}},
		{nodes: []string{ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode, unknownNode}, workerID: 3, expected: []string{unknownNode, ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode}},
		// Workers 4 to 7 have the preferred nodes of workers 0 to 3, and the same walks.
		{nodes: []string{ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode, unknownNode}, workerID: 4, expected: []string{ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode, unknownNode}},
		{nodes: []string{ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode, unknownNode}, workerID: 5, expected: []string{storeGatewayNode, ingesterAndStoreGatewayNode, unknownNode, ingesterNode}},
		{nodes: []string{ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode, unknownNode}, workerID: 6, expected: []string{ingesterAndStoreGatewayNode, unknownNode, ingesterNode, storeGatewayNode}},
		{nodes: []string{ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode, unknownNode}, workerID: 7, expected: []string{unknownNode, ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode}},
		{nodes: []string{storeGatewayNode, ingesterAndStoreGatewayNode, ingesterNode}, workerID: 3, expected: []string{ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode}},
		{nodes: []string{storeGatewayNode, ingesterAndStoreGatewayNode, ingesterNode}, workerID: 7, expected: []string{ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode}},
		{nodes: []string{storeGatewayNode, ingesterAndStoreGatewayNode}, workerID: 0, expected: []string{storeGatewayNode, ingesterAndStoreGatewayNode}},
		// Worker 3 has unknown as its preferred node. Its walk is ingester, store-gateway, ingester-and-store-gateway.
		{nodes: []string{storeGatewayNode, ingesterAndStoreGatewayNode}, workerID: 3, expected: []string{storeGatewayNode, ingesterAndStoreGatewayNode}},
		// Worker 1 has store-gateway as its preferred node. Its walk is ingester-and-store-gateway, unknown, ingester.
		{nodes: []string{ingesterAndStoreGatewayNode, unknownNode}, workerID: 1, expected: []string{ingesterAndStoreGatewayNode, unknownNode}},
		{nodes: []string{storeGatewayNode}, workerID: 0, expected: []string{storeGatewayNode}},
		// With the strong read consistency entry, worker 3 prefers strong-read-consistency and worker 4 prefers unknown.
		{nodeOrder: strongNodeOrder, nodes: strongNodeOrder, workerID: 3, expected: []string{"strong-read-consistency", unknownNode, ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode}},
		{nodeOrder: strongNodeOrder, nodes: strongNodeOrder, workerID: 4, expected: []string{unknownNode, ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode, "strong-read-consistency"}},
	} {
		visits := &visitAlgo{}
		algo := newConsumerWorkerPreferredNodeAlgoForTest()
		if tc.nodeOrder != nil {
			algo = NewConsumerWorkerPreferredNodeAlgo(tc.nodeOrder)
		}
		tree, err := NewTree(algo, visits)
		require.NoError(t, err)
		for _, node := range tc.nodes {
			require.NoError(t, tree.EnqueueBackByPath(QueuePath{node, "tenant-1"}, node))
		}

		_, obj := tree.Dequeue(&DequeueArgs{WorkerID: tc.workerID})
		require.Nil(t, obj)
		require.Equal(t, tc.expected, visits.visits, "nodes %v, worker %d", tc.nodes, tc.workerID)
	}
}

// When every node exists, WalkSteps gives the index of each node in the dequeue order of the worker.
func TestWalkSteps(t *testing.T) {
	for _, nodeOrder := range [][]string{
		{ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode, unknownNode},
		{ingesterNode, storeGatewayNode, ingesterAndStoreGatewayNode, "strong-read-consistency", unknownNode},
	} {
		for workerID := range 12 {
			visits := &visitAlgo{}
			tree, err := NewTree(NewConsumerWorkerPreferredNodeAlgo(nodeOrder), visits)
			require.NoError(t, err)
			for _, node := range nodeOrder {
				require.NoError(t, tree.EnqueueBackByPath(QueuePath{node, "tenant-1"}, node))
			}

			_, obj := tree.Dequeue(&DequeueArgs{WorkerID: workerID})
			require.Nil(t, obj)
			require.Len(t, visits.visits, len(nodeOrder))
			for steps, node := range visits.visits {
				require.Equal(t, steps, WalkSteps(nodeOrder, workerID, node), "node order %v, worker %d, node %s", nodeOrder, workerID, node)
			}
		}
	}
}

// A child node outside nodeOrder would never be dequeued, so the algorithm panics for it.
func TestConsumerWorkerPreferredNodeAlgo_ChildOutsideNodeOrderPanics(t *testing.T) {
	tree, err := NewTree(newConsumerWorkerPreferredNodeAlgoForTest(), NewRoundRobinState())
	require.NoError(t, err)
	require.PanicsWithValue(t, `child node "other" is outside the node order [ingester store-gateway ingester-and-store-gateway unknown]`, func() {
		require.NoError(t, tree.EnqueueBackByPath(QueuePath{"other", "tenant-1"}, "item"))
	})
}

// The algorithm keeps a node that a dequeue empties.
// The tree reports empty when every node of the first layer is empty.
func TestConsumerWorkerPreferredNodeAlgo_KeepsEmptiedNode(t *testing.T) {
	tree, err := NewTree(newConsumerWorkerPreferredNodeAlgoForTest(), NewRoundRobinState())
	require.NoError(t, err)
	require.NoError(t, tree.EnqueueBackByPath(QueuePath{ingesterNode, "tenant-1"}, "ing-1"))
	require.NoError(t, tree.EnqueueBackByPath(QueuePath{storeGatewayNode, "tenant-1"}, "sg-1"))

	// Worker 0 prefers ingester.
	_, v := tree.Dequeue(&DequeueArgs{WorkerID: 0})
	require.Equal(t, "ing-1", v)
	require.NotNil(t, tree.GetNode(QueuePath{ingesterNode}))
	require.False(t, tree.IsEmpty())

	_, v = tree.Dequeue(&DequeueArgs{WorkerID: 0})
	require.Equal(t, "sg-1", v)
	require.NotNil(t, tree.GetNode(QueuePath{storeGatewayNode}))
	require.True(t, tree.IsEmpty())
}

// With querier shuffle sharding, the preferred node can hold only tenants of other consumers.
// The consumer-worker then walks to a node that has a tenant for its consumer.
func TestConsumerWorkerPreferredNodeAlgo_ShuffleSharding(t *testing.T) {
	tenants := NewTenantConsumerQueuingAlgorithm()
	tree, err := NewTree(newConsumerWorkerPreferredNodeAlgoForTest(), tenants)
	require.NoError(t, err)

	require.NoError(t, tree.EnqueueBackByPath(QueuePath{ingesterNode, "tenant-a"}, "ing-a"))
	require.NoError(t, tree.EnqueueBackByPath(QueuePath{storeGatewayNode, "tenant-b"}, "sg-b"))
	tenants.SetConsumersForTenant("tenant-a", map[ConsumerID]struct{}{"consumer-2": {}})
	tenants.SetConsumersForTenant("tenant-b", map[ConsumerID]struct{}{"consumer-1": {}})

	// Worker 0 of consumer-1 prefers the ingester node, which has only a tenant of consumer-2.
	path, obj := tree.Dequeue(&DequeueArgs{ConsumerID: "consumer-1", WorkerID: 0, LastTenantIndex: -1})
	require.Equal(t, QueuePath{storeGatewayNode, "tenant-b"}, path)
	require.Equal(t, "sg-b", obj)
}

// BenchmarkConsumerWorkerPreferredNodeAlgo_Dequeue compares a dequeue with the queue priority algorithm and with the preferred node algorithm.
// Each dequeue is for worker 0 of consumer-1.
// Worker 0 has the ingester node as its preferred node.
func BenchmarkConsumerWorkerPreferredNodeAlgo_Dequeue(b *testing.B) {
	roots := []struct {
		name    string
		newAlgo func() QueuingAlgorithm
	}{
		{name: "queue_priority", newAlgo: func() QueuingAlgorithm { return NewConsumerWorkerQueuePriorityAlgo() }},
		{name: "preferred_node", newAlgo: newConsumerWorkerPreferredNodeAlgoForTest},
	}
	dequeueArgs := &DequeueArgs{ConsumerID: "consumer-1", WorkerID: 0, LastTenantIndex: newConsumerTenantIndex}

	for _, root := range roots {
		// The ingester queue is empty, so the tree has no ingester node.
		b.Run(root.name+"/preferred_node_empty", func(b *testing.B) {
			tree, err := NewTree(root.newAlgo(), NewRoundRobinState())
			require.NoError(b, err)
			for i := range 100 {
				require.NoError(b, tree.EnqueueBackByPath(QueuePath{storeGatewayNode, "tenant-1"}, i))
			}
			benchmarkDequeue(b, tree, dequeueArgs)
		})

		b.Run(root.name+"/preferred_node_has_requests", func(b *testing.B) {
			tree, err := NewTree(root.newAlgo(), NewRoundRobinState())
			require.NoError(b, err)
			for i := range 100 {
				require.NoError(b, tree.EnqueueBackByPath(QueuePath{ingesterNode, "tenant-1"}, i))
				require.NoError(b, tree.EnqueueBackByPath(QueuePath{storeGatewayNode, "tenant-1"}, i))
			}
			benchmarkDequeue(b, tree, dequeueArgs)
		})

		// With querier shuffle sharding, the ingester node holds only tenants of consumer-2.
		// The only tenant of consumer-1 is in the store-gateway node.
		// The queue priority algorithm does not walk, so its dequeue finds nothing.
		for _, tenants := range []int{10, 100, 1000} {
			b.Run(fmt.Sprintf("%s/preferred_node_other_consumers_%d_tenants", root.name, tenants), func(b *testing.B) {
				tenantAlgo := NewTenantConsumerQueuingAlgorithm()
				tree, err := NewTree(root.newAlgo(), tenantAlgo)
				require.NoError(b, err)
				for i := range tenants {
					tenantID := fmt.Sprintf("other-%d", i)
					require.NoError(b, tree.EnqueueBackByPath(QueuePath{ingesterNode, tenantID}, i))
					tenantAlgo.SetConsumersForTenant(tenantID, map[ConsumerID]struct{}{"consumer-2": {}})
				}
				for i := range 100 {
					require.NoError(b, tree.EnqueueBackByPath(QueuePath{storeGatewayNode, "tenant-1"}, i))
				}
				tenantAlgo.SetConsumersForTenant("tenant-1", map[ConsumerID]struct{}{"consumer-1": {}})
				benchmarkDequeue(b, tree, dequeueArgs)
			})
		}
	}
}

// benchmarkDequeue enqueues each dequeued item back, so the tree keeps its shape.
func benchmarkDequeue(b *testing.B, tree Tree, dequeueArgs *DequeueArgs) {
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		path, item := tree.Dequeue(dequeueArgs)
		if item == nil {
			continue
		}
		if err := tree.EnqueueBackByPath(path, item); err != nil {
			b.Fatal(err)
		}
	}
}
