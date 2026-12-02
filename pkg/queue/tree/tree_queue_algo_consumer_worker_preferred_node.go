// SPDX-License-Identifier: AGPL-3.0-only

package tree

import (
	"slices"
)

// ConsumerWorkerPreferredNodeAlgo implements QueuingAlgorithm with a preferred node per consumer-worker.
// The integer WorkerID % len(preferredNodes) selects the preferred node of a consumer-worker.
// The mapping does not change when the tree deletes an empty node or creates it again.
//
// A consumer-worker dequeues from its preferred node first.
// When its preferred node is missing or has nothing to dequeue for it, the consumer-worker walks over the other nodes that exist.
// The walk takes them in nodeNames order, from position WorkerID % the number of those nodes.
// The walk depends only on the WorkerID and on the nodes that exist, so consumer-workers share no walk state.
//
// Consumer-workers dequeue from a node outside preferredNodes only in a walk.
type ConsumerWorkerPreferredNodeAlgo struct {
	preferredNodes []string
	// nodeNames holds preferredNodes, then each other node name in the order of its first enqueue.
	nodeNames []string

	currentWorkerID int
	// dequeueOrder holds the node names for the current dequeue: the preferred node, then the walk.
	dequeueOrder []string
	// walk is a buffer for the other nodes that exist.
	walk []string
}

// PreferredNode returns the preferred node of workerID, preferredNodes[workerID % len(preferredNodes)].
// It returns an empty string when preferredNodes is empty.
func PreferredNode(preferredNodes []string, workerID int) string {
	if len(preferredNodes) == 0 {
		return ""
	}
	return preferredNodes[workerID%len(preferredNodes)]
}

func NewConsumerWorkerPreferredNodeAlgo(preferredNodes []string) *ConsumerWorkerPreferredNodeAlgo {
	return &ConsumerWorkerPreferredNodeAlgo{
		preferredNodes: preferredNodes,
		nodeNames:      slices.Clone(preferredNodes),
	}
}

func (qa *ConsumerWorkerPreferredNodeAlgo) setup(dequeueArgs *DequeueArgs) {
	qa.currentWorkerID = dequeueArgs.WorkerID
}

func (qa *ConsumerWorkerPreferredNodeAlgo) addChildNode(parent, child *Node) {
	parent.queueMap[child.Name()] = child
	if !slices.Contains(qa.nodeNames, child.Name()) {
		qa.nodeNames = append(qa.nodeNames, child.Name())
	}
}

// dequeueSelectNode returns the node at position node.childrenChecked in dequeueOrder.
// The tree increments node.childrenChecked after each node that has nothing to dequeue.
// At the first check of a dequeue, it sets dequeueOrder to the preferred node, if it exists, then the walk.
func (qa *ConsumerWorkerPreferredNodeAlgo) dequeueSelectNode(node *Node) *Node {
	if node.childrenChecked == 0 {
		preferredNode := PreferredNode(qa.preferredNodes, qa.currentWorkerID)
		qa.walk = qa.walk[:0]
		for _, name := range qa.nodeNames {
			if _, ok := node.queueMap[name]; ok && name != preferredNode {
				qa.walk = append(qa.walk, name)
			}
		}
		qa.dequeueOrder = qa.dequeueOrder[:0]
		if _, ok := node.queueMap[preferredNode]; ok {
			qa.dequeueOrder = append(qa.dequeueOrder, preferredNode)
		}
		for i := range qa.walk {
			qa.dequeueOrder = append(qa.dequeueOrder, qa.walk[(qa.currentWorkerID+i)%len(qa.walk)])
		}
	}
	if node.childrenChecked < len(qa.dequeueOrder) {
		return node.queueMap[qa.dequeueOrder[node.childrenChecked]]
	}
	return nil
}

// dequeueUpdateState deletes the dequeued-from node if it is empty.
func (qa *ConsumerWorkerPreferredNodeAlgo) dequeueUpdateState(node *Node, dequeuedFrom *Node) {
	if dequeuedFrom != nil && dequeuedFrom.IsEmpty() {
		delete(node.queueMap, dequeuedFrom.Name())
	}
}
