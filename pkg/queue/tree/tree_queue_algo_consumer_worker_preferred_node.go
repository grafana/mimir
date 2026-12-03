// SPDX-License-Identifier: AGPL-3.0-only

package tree

import (
	"fmt"
	"slices"

	"github.com/antithesishq/antithesis-sdk-go/assert"
)

// ConsumerWorkerPreferredNodeAlgo implements QueuingAlgorithm with a preferred node per consumer-worker.
// The integer WorkerID % len(nodeOrder) selects the preferred node of a consumer-worker.
// The algorithm keeps a node when a dequeue empties it, so neither the mapping nor the walk changes.
//
// A consumer-worker dequeues from its preferred node first.
// When its preferred node is missing or has nothing to dequeue for it, the consumer-worker walks over the other nodes.
// The walk takes the other entries of nodeOrder from position WorkerID % (len(nodeOrder) - 1), with wrap.
// It skips a node that the tree has not created yet. WalkPosition gives the position of a node in the walk.
// The walk depends only on the WorkerID and on nodeOrder, so consumer-workers share no walk state.
//
// Every child node must be in nodeOrder, because the walk takes only the nodes in nodeOrder.
// addChildNode panics for any other child. The queue broker files other queue dimensions under unknown.
type ConsumerWorkerPreferredNodeAlgo struct {
	// nodeOrder holds the name of every child node. It does not change.
	nodeOrder []string

	currentWorkerID int
	// dequeueOrder holds the node names for the current dequeue: the preferred node, then the walk.
	dequeueOrder []string
}

// PreferredNode returns the preferred node of workerID, nodeOrder[workerID % len(nodeOrder)].
// It returns an empty string when nodeOrder is empty.
func PreferredNode(nodeOrder []string, workerID int) string {
	if len(nodeOrder) == 0 {
		return ""
	}
	return nodeOrder[workerID%len(nodeOrder)]
}

// WalkPosition returns the position of node in the walk of workerID over nodeOrder.
// It is 0 for the preferred node of workerID, 1 for the first node of the walk, and so on.
// node must be in nodeOrder.
func WalkPosition(nodeOrder []string, workerID int, node string) int {
	preferred := workerID % len(nodeOrder)
	index := slices.Index(nodeOrder, node)
	if index == preferred {
		return 0
	}
	// other is the index of node among the entries other than the preferred one.
	other := index
	if index > preferred {
		other--
	}
	others := len(nodeOrder) - 1
	return (other-workerID%others+others)%others + 1
}

func NewConsumerWorkerPreferredNodeAlgo(nodeOrder []string) *ConsumerWorkerPreferredNodeAlgo {
	return &ConsumerWorkerPreferredNodeAlgo{nodeOrder: nodeOrder}
}

func (qa *ConsumerWorkerPreferredNodeAlgo) setup(dequeueArgs *DequeueArgs) {
	qa.currentWorkerID = dequeueArgs.WorkerID
}

func (qa *ConsumerWorkerPreferredNodeAlgo) addChildNode(parent, child *Node) {
	if !slices.Contains(qa.nodeOrder, child.Name()) {
		assert.Unreachable("child node is outside the node order", map[string]any{
			"child":      child.Name(),
			"node_order": qa.nodeOrder,
		})
		panic(fmt.Sprintf("child node %q is outside the node order %v", child.Name(), qa.nodeOrder))
	}
	parent.queueMap[child.Name()] = child
}

// dequeueSelectNode returns the node at position node.childrenChecked in dequeueOrder.
// The tree increments node.childrenChecked after each node that has nothing to dequeue.
// At the first check of a dequeue, it sets dequeueOrder to the preferred node, then the walk, without the nodes that do not exist.
func (qa *ConsumerWorkerPreferredNodeAlgo) dequeueSelectNode(node *Node) *Node {
	if node.childrenChecked == 0 {
		qa.dequeueOrder = qa.dequeueOrder[:0]
		preferred := qa.currentWorkerID % len(qa.nodeOrder)
		others := len(qa.nodeOrder) - 1
		for position := range len(qa.nodeOrder) {
			index := preferred
			if position > 0 {
				// The walk takes the entries other than the preferred one, from WorkerID % others, with wrap.
				index = (qa.currentWorkerID%others + position - 1) % others
				if index >= preferred {
					index++
				}
			}
			if _, ok := node.queueMap[qa.nodeOrder[index]]; ok {
				qa.dequeueOrder = append(qa.dequeueOrder, qa.nodeOrder[index])
			}
		}
	}
	if node.childrenChecked < len(qa.dequeueOrder) {
		return node.queueMap[qa.dequeueOrder[node.childrenChecked]]
	}
	return nil
}

// dequeueUpdateState keeps the dequeued-from node, also when it is empty.
// The tree reports empty when every node of the first layer is empty.
func (qa *ConsumerWorkerPreferredNodeAlgo) dequeueUpdateState(*Node, *Node) {}
