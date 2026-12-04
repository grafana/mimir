# Query Request Queue Design: Queue Splitting and Prioritization

The scheduler's query request queue is provided by the generic `Queue` (in `pkg/queue`),
wrapped by a thin scheduler-specific `schedulerQueue`.
The wrapper applies the scheduler's queue logic:
it derives the first queue dimension (the query component) from the annotation that the query-frontend attaches to the request,
looks up the per-tenant max-queriers limit from the configured limits,
and owns the `QueryComponentUtilization` tracker.
The `Queue` underneath is responsible for all decisions regarding enqueuing and dequeuing of query requests.

While the `Queue`'s responsibilities are relatively broad, including management of
querier-worker connection lifecycles and graceful startup/shutdown,
the queuing logic is isolated into a "tree queue" structure and its associated queue algorithms.

## Tree Queue: What and Why

The "tree queue" structure serves as a discrete priority queue.
Requests are split into many queues, each of which is located at a leaf node in the tree structure.

The tree structure enables some of the specific requirements of our queue selection algorithms:

1. The system must select a queue to dequeue from based on two independent algorithms, each with their own state:
   1. A query component selection for isolation of query component latency effects
   1. A global tenant rotation for tenant fairness, with configurable shuffle-sharding
1. There is a decision hierarchy between the two queue selection algorithms
   1. For the same inputs, queue selection first by query component, then by tenant
      will often result in a different outcome than queue selection first by tenant, then by query component
   1. In order to effectively isolate query component latency effects,
      the query component selection algorithm must take precedence over tenant rotation
1. The tenant rotation algorithm can reject all queue options presented to it when shuffle-sharding is enabled;
   1. In order to minimize idle querier capacity, the system must be able to
      return up to the query component selection level to continue the search

These requirements lend themselves to a search tree or decision tree structure;
the levels of the tree express a clear hierarchy of decisonmaking between the two algorithms,
and the depth-first traversal provides a familiar pattern for searching for a leaf node to dequeue from.

### Diagram: Dequeue Decision Tree (Simplified)

> [!NOTE]
> The system maintains a fourth query component, `unknown`, which is treated the same as `ingester-and-store-gateway`.
> The `unknown` query component node and its subtree are omitted from diagrams in this doc for simplicity.
> When `-query-frontend.strong-read-consistency-queue-enabled` is true, a fifth query component, `strong-read-consistency`,
> holds the strong read consistency requests that query ingesters. The diagrams omit it too.
> With preferred query components and without the strong read consistency entry, the `unknown` node holds them.

```mermaid
---
title: Dequeue Decision Tree (Simplified)
config:
  theme: default
---

%%{init: {"flowchart": {"htmlLabels": false}} }%%

graph TB
    queryComponentAlgo["`
       select query component node by querier-worker ID
    `"]
    style queryComponentAlgo fill:white,stroke:lightgray,stroke-dasharray:5


    root(["`**root**

    `"])

    root~~~tenandShardAlgo["
        select tenant by global tenant rotation
    "]

    style tenandShardAlgo fill:white,stroke:lightgray,stroke-dasharray:5

    ingester(["`**ingester**`"])
    storeGateway(["`**store-gateway**`"])

    both(["`**ingester +

    store-gateway**`"])

    root<-->ingester
    root<-->storeGateway
    root<-->both

    ingester-tenant1(["`**tenant-1**

    [queue node]
    `"])
    ingester-tenant2(["`**tenant-2**

    [queue node]
    `"])

    storeGateway-tenant1(["`**tenant-1**

    [queue node]
    `"])
    storeGateway-tenant2(["`**tenant-2**

    [queue node]
    `"])

    both-tenant1(["`**tenant-1**

    [queue node]
    `"])
    both-tenant2(["`**tenant-2**

    [queue node]
    `"])

    ingester<-->ingester-tenant1
    ingester<-->ingester-tenant2


    storeGateway<-->storeGateway-tenant1
    storeGateway<-->storeGateway-tenant2

    both<-->both-tenant1
    both<-->both-tenant2

```

### Enqueuing to the Tree Queue

On enqueue, we partition requests into separate queues based on two static properties of the query request:

- the "expected query component", determined by the time range of the query and the Mimir deployment configuration
  - `ingester`, `store-gateway`, `ingester-and-store-gateway`, `strong-read-consistency`, or `unknown`
- the tenant ID of the request

These properties are used to place the request into a queue at a leaf node.
A request from `tenant-1` which is expected to only utilize ingesters
will be enqueued at the leaf node reached by the path `root -> ingester -> tenant-1`.

This results in `O(m * n)` queues in the tree structure:

- `m` is the number of active query component nodes; `m` is always `<= 5`
- `n` is the number of active tenant nodes; `n` is only bounded by the total active tenant count in a multi-tenant Mimir deployment

### Dequeuing from the Tree Queue

On dequeue, we perform a depth-first search of the tree to select a leaf node to dequeue from.
Each of the two non-leaf levels of the tree uses a different algorithm to select the next child node.

1. At the root node level, one algorithm selects one of five possible query component child nodes.
1. At query component level, the other algorithm attempts to select a tenant-specific child node.
   1. due to tenant-querier shuffle sharding, it is possible that none of the tenant nodes
      can be selected for dequeuing for the current querier.
1. If a tenant node is selected, the search dequeues from it as it has reached a leaf node.
1. If no tenant node is selected, the search returns back up to the root node level
   and selects the next query component child node to continue the search from.

### Diagram: Dequeue Decision Tree (Full)

```mermaid
---
title: Dequeue Decision Tree (Full)
config:
  theme: default
---

%%{init: {"flowchart": {"htmlLabels": false}} }%%

graph TB

    request((("`
    **dequeue request**
    querierID
    workerID
    lastTenantIndex
    `")))

    subgraph rootLayer ["**root layer**"]
        queryComponentAlgo["`
            **query component
            node selection algorithm:**
            select starting query component by querier-worker ID;
            move on to next query component node only if DFS exhausted
        `"]
        style queryComponentAlgo fill:white,stroke:lightgray,stroke-dasharray:5

    root(["**root**"])
    end
    request-->root

    subgraph queryComponentLayer ["**query component layer**"]
        tenandShardAlgo["`
            **tenant shuffle shard
            node selection algorithm:**
            select next tenant in global rotation;
            start after lastTenantIndex,
            move on to next tenant node if tenant not sharded to querier
        `"]
        style tenandShardAlgo fill:white,stroke:lightgray,stroke-dasharray:5

        ingester(["`**ingester**`"])
        storeGateway(["`**store-gateway**`"])
        both(["`**ingester + store-gateway**`"])
    end

        %% root~~~tqasDescribe
        root-->|search subtree for next sharded tenant|ingester
        ingester-->|no sharded tenant found|root

        root-->|search subtree for next sharded tenant|storeGateway
        storeGateway-->|no sharded tenant found|root

        root-->|search subtree for next sharded tenant|both
        both-->|no sharded tenant found|root


    subgraph tenantLayer ["**tenant layer (leaf)**"]
        leafAlgo["`
        **dequeue:**
        No further node selection at leaf node level;
        any existing node has a non-empty queue
        `"]
        style leafAlgo fill:white,stroke:lightgray,stroke-dasharray:5

        ingester-tenant1([**tenant-1**])
        ingester-tenant2([**tenant-2**])

        storeGateway-tenant1([**tenant-1**])
        storeGateway-tenant2([**tenant-2**])

        both-tenant1([**tenant-1**])
        both-tenant3([**tenant-3**])
    end

    ingester-->|sharded to querierID?|ingester-tenant1
    ingester-tenant1-->|no|ingester
    ingester-->|sharded to querierID?|ingester-tenant2
    ingester-tenant2-->|no|ingester

    storeGateway-->|sharded to querierID?|storeGateway-tenant1
    storeGateway-tenant1-->|no|storeGateway
    storeGateway-->|sharded to querierID?|storeGateway-tenant2
    storeGateway-tenant2-->|no|storeGateway

    both-->|sharded to querierID?|both-tenant1
    both-tenant1-->|no|both
    both-->|sharded to querierID?|both-tenant3
    both-tenant3-->|no|both

    dequeue-ingester-tenant1[[dequeue for ingester,  tenant1]]
    dequeue-ingester-tenant2[[dequeue for ingester, tenant2]]
    ingester-tenant1-->|yes|dequeue-ingester-tenant1
    ingester-tenant2-->|yes|dequeue-ingester-tenant2

    dequeue-storeGateway-tenant1[[dequeue for store-gateway, tenant1]]
    dequeue-storeGateway-tenant2[[dequeue for store-gateway, tenant2]]
    storeGateway-tenant1-->|yes|dequeue-storeGateway-tenant1
    storeGateway-tenant2-->|yes|dequeue-storeGateway-tenant2

    dequeue-both-tenant1[[dequeue for ingester+store-gateway,  tenant1]]
    dequeue-both-tenant3[[dequeue for ingester+store-gateway, tenant3]]
    both-tenant1-->|yes|dequeue-both-tenant1
    both-tenant3-->|yes|dequeue-both-tenant3
```

## Deep Dive: Queue Selection Algorithms

### Context & Requirements

### Original State: Queue Splitting by Tenant

The `Queue` originally utilized only a single dimension of queue splitting, by tenant.
This approach served two purposes:

1. tenant fairness via a simple round-robin between all tenants with non-empty query request queues
1. rudimentary tenant isolation via shuffle-shard assignment of noisy tenants to only a subset of queriers

While this inter-tenant Quality-of-Service approach has worked well,
other QoS issues have arisen from the varying characteristics of Mimir's two "query components":
ingesters and store-gateways, which are called by the queriers to fetch TSDB data for executing queries.

### New Requirement: Isolating Query Component Latency Effects

Ingesters serve requests for recent data, and store-gateways serve requests for older data.
While queries can span the time periods served by both query components,
many requests are served by only one of the two components.

Ingesters and store-gateways tend to experience issues independently of one another,
but when one component was in a degraded state, _all_ queries would wait in the queue behind the slow queries,
causing high latency and timeouts for queries which could have been serviced by the non-degraded query component.

#### Goals

The primary goal of the new design solution is to keep queries which only require the non-degraded query component
moving through the queue and being processed, rather than waiting in the queue behind the slow queries.

#### Non-Goals

In real-world scenarios queries to the degraded query component are often slow enough to hit timeouts,
and the majority of those queries will be expected to fail until the component recovers.
It is not a goal of the new design to solve the problem of latency in the degraded query component,
whether through rate limiting of the queries dequeued to that component or through any other intervention.

#### Constraints

The solution should maintain high utilization of queriers while there are still any requests in the queue.
Querier capacity should not be permanently "reserved" for any query type;
as there is no guarantee of when that query type will be enqueued again,
permanent capacity reservation could result in resource under-utilization and waste.

### Solution 1: Queue Splitting by Query Component and Query Component Selection by Round-Robin

Tenant queues were split again by query component, resulting in up to four queues per tenant.

With queues now split and selected by two dimensions rather than one,
we introduced the "tree queue" structure, inspired by Loki's implementation.

This solution attempted to minimize the complexity of changes:

1. the tenant selection algorithm was kept higher in the tree
   and therefore took priority over the query component queue selection algorithm.
1. the query component selection algorithm was a simple round-robin.

These design decisions resulted in severe limitations in Solution 1's ability to isolate query component latency,
as determined through benchmarks, simulations, and observation in production environments.

#### Limitation 1 (minor): Tenant Selection Priority over Query Component Selection

The fact that the tenant selection was given priority over query-component selection
meant that a tenant's query traffic profile could override the query component round-robin.

If the tenant rotation had selected `tenant-1` which was only sending ingester queries at the time,
the round-robin algorithm could only select the ingester queue from the child queue nodes for `tenant-1`,
overriding the intended progression of the query component round-robin.

#### Limitation 2 (major): Inability to Prevent Processing Time Dominance by Slow Queries

A vanilla round-robin algorithm does not sufficiently guard against a high-latency component
saturating all or nearly all connections with requests in flight in the slow component.
Despite rotating which query component is dequeued for, utilization of the querier-worker connection pool
as measured by inflight query processing time will grow asymptotically to be dominated by the slow query component.

### Solution 2: Query Component Selection to Solve Processing Time Dominance by Slow Queries

Limitation 1 was addressed by inverting the decision hierarchy of the two queue selection algorithms in the tree.

Limitation 2 required more analysis and a new approach to the query component selection.

#### Modeling the Problem

To demonstrate the issue, we simplify the system to two query components and four querier connections.
Queries to the "slow" query component take 8 ticks to process while queries to the "fast" query component take 1 tick.
The round-robin selection advances from fast to slow or vice versa with each dequeue.

In 64 ticks (16 each for 4 connections), the system:

- dequeues and starts processing 16 queries: 8 fast, 8 slow
- completes processing 13 queries: 8 fast, 5 slow
- spends 8 ticks processing the fast queries
- spends 56 ticks processing the slow queries

##### Diagram: Query Processing Time Utilization with Round-Robin

```mermaid
---
title: Query Processing Time Utilization with Round-Robin
config:
  gantt:
    displayMode: compact
    numberSectionStyles: 2
  theme: default
---
gantt
    dateFormat ss
    axisFormat %S
    tickInterval 1second

    section consumer-1
        fast        :active, c1-1, 00, 1s
        fast        :active, c1-2, 01, 1s
        fast        :active, c1-3, 02, 1s
        slow        :done, c1-4, 03, 8s
        slow...     :done, c1-5, 11, 5s

    section consumer-2
        slow        :done, c2-1, 00, 8s
        fast        :active, c2-2, 08, 1s
        fast        :active, c2-3, 09, 1s
        fast        :active, c2-4, 10, 1s
        fast        :active, c2-5, 11, 1s
        slow...     :done, c2-6, 12, 4s

    section consumer-3
        fast        :active, c3-1, 00, 1s
        slow        :done, c3-2, 01, 8s
        slow...     :done, c3-3, 09, 7s

    section consumer-4
        slow        :done, c4-1, 00, 8s
        slow        :done, c4-2, 08, 8s

```

<!--The structure had a simple hashmap mapping tenant IDs to a queue,-->
<!--and rotated through a global list of active tenantIDs.-->
<!--to select the next tenant sharded to the waiting querier.-->

### Solution: Query Component Partitioning by Querier-Worker

This solution is inspired by a research paper from Brown University and Microsoft:
[Two-Dimensional Fair Queuing for Multi-Tenant Cloud Services](https://people.mpi-sws.org/~jcmace/papers/mace20162dfq.pdf).

Querier-worker connections are partitioned evenly across up to five possible query-component nodes
with a modulo of the querier-worker connection ID across the ordered list of nodes.

Ex:
Assume a query component node order of `[ingester, store-gateway, ingester-and-store-gateway, unknown]`.

- querier-worker connection IDs `0`, `4`, `8`, etc. would be assigned to `ingester`
- querier-worker connection IDs `1`, `5`, `9`, etc. would be assigned to `store-gateway`
- etc. for `ingester-and-store-gateway`, and `unknown`

We conservatively expect degradation of the store-gateway query component will cause high latency
for the queries in the `store-gateway`, `ingester-and-store-gateway`, and `unknown` queues,
but by partitioning the querier-worker connections evenly across the four queues of this example,
25% of connections remain "reserved" to process queries from the `ingester` queue.
When all five query component nodes exist, the share is 20%.

The primary measure of success is the servicing of the queries to the non-degraded query component,

#### Modeling the Solution

Again we simplify the system to two query components and four querier connections.
Queries to the "slow" query component take 8 ticks to process while queries to the "fast" query component take 1 tick.

In 64 ticks (16 each for 4 connections), the new system:

- dequeues and starts processing 36 queries: 32 fast, 4 slow
- completes processing 36 queries: 32 fast, 4 slow
- spends 32 ticks processing the fast queries
- spends 32 ticks processing the slow queries

Compare with the `Query Processing Time Utilization with Round-Robin` results and diagram above.
The new system allocates more query processing time to the fast queries
and completes 8x more fast queries than the original system in the same time period.

##### Diagram: Query Processing Time Utilization with Querier-Worker Queue Prioritization

```mermaid
---
title: Query Processing Time Utilization with Querier-Worker Queue Prioritization
config:
  gantt:
    displayMode: compact
    numberSectionStyles: 2
  theme: default
---
gantt
    dateFormat ss
    axisFormat %S
    tickInterval 1second

    section consumer-1
        fast        :active, c1-1, 00, 1s
        fast        :active, c1-2, 01, 1s
        fast        :active, c1-3, 02, 1s
        fast        :active, c1-4, 03, 1s
        fast        :active, c1-5, 04, 1s
        fast        :active, c1-6, 05, 1s
        fast        :active, c1-7, 06, 1s
        fast        :active, c1-8, 07, 1s
        fast        :active, c1-9, 08, 1s
        fast        :active, c1-10, 09, 1s
        fast        :active, c1-11, 10, 1s
        fast        :active, c1-12, 11, 1s
        fast        :active, c1-13, 12, 1s
        fast        :active, c1-14, 13, 1s
        fast        :active, c1-15, 14, 1s
        fast        :active, c1-16, 15, 1s

    section consumer-2
        fast        :active, c2-1, 00, 1s
        fast        :active, c2-2, 01, 1s
        fast        :active, c2-3, 02, 1s
        fast        :active, c2-4, 03, 1s
        fast        :active, c2-5, 04, 1s
        fast        :active, c2-6, 05, 1s
        fast        :active, c2-7, 06, 1s
        fast        :active, c2-8, 07, 1s
        fast        :active, c2-9, 08, 1s
        fast        :active, c2-10, 09, 1s
        fast        :active, c2-11, 10, 1s
        fast        :active, c2-12, 11, 1s
        fast        :active, c2-13, 12, 1s
        fast        :active, c2-14, 13, 1s
        fast        :active, c2-15, 14, 1s
        fast        :active, c2-16, 15, 1s


    section consumer-3
        slow        :done, c3-1, 00, 8s
        slow        :done, c3-2, 08, 8s

    section consumer-4
        slow        :done, c4-1, 00, 8s
        slow        :done, c4-2, 08, 8s

```

#### Caveats: Corner Cases and Things to Know

###### Queue Starvation Due to Low `-querier.max-concurrent` Values

If there are fewer querier-worker connections per querier to the request queue than query-component nodes,
a query-component node can be starved of connections.
To prevent this, the querier creates at least 4 connections to each scheduler,
ignoring any `-querier.max-concurrent` value below 4.
When `-querier.strong-read-consistency-queue-enabled` is true, the minimum is 5,
for the fifth `strong-read-consistency` node.
Before a query-frontend enables `-query-frontend.strong-read-consistency-queue-enabled`,
every querier must run with `-querier.strong-read-consistency-queue-enabled`.

##### Strong Read Consistency Requests Share One Query Component Node

The `strong-read-consistency` node holds the strong read consistency requests that read only ingesters.
It also holds the strong read consistency requests that read ingesters and store-gateways.
When store-gateways are slow, a strong ingester-only request can wait behind strong requests that read store-gateways.
Without `-query-frontend.strong-read-consistency-queue-enabled`, the `ingester` node keeps ingester-only requests
apart from the requests that read store-gateways.
A tenant with strong as its default read consistency sends every request that reads ingesters to this node.
A separate strong node for the ingester-and-store-gateway requests is a possible follow-up.
It adds a sixth node, so the querier minimum per query-scheduler becomes 6.

##### Uneven Distribution Querier-Worker Connections Across Query Component Nodes

When the total number of querier-worker connections is not evenly divisible by the number of query component nodes,
the modulo distribution will be uneven, with some nodes being assigned one extra connection.
This is not considered to be an issue.
Queue nodes are deleted as queues are cleared, then recreated in whichever order new queries arrive.
Changes in node count and order over time in turn shuffle which node(s) receive the extra connections.

##### Empty Queue Node Deletion Can Cause Temporary Starvation

As mentioned above, when a queue node is emptied it is deleted from the tree structure
and cannot be selected by the queue selection algorithms.
This can result in the following scenario:

1. Queries to store-gateways are experiencing high latency, causing backup
   in the `store-gateway`, `ingester-and store-gateway`, and `unknown queues`.
2. The ingester-only queries continue to be dequeued and processed by the querier-worker connections prioritized to the `ingester` node.
3. The ingester-only queue is emptied and the `ingester` node is deleted from the tree.
4. The querier-worker connections are now evenly distributed across the remaining three nodes,
   and _all_ connections are now stuck working on slow queries touching the degraded store-gateways.
5. More ingester-only queries arrive and are enqueued at the `ingester` node,
   but no querier-worker connections are available to dequeue them.

This scenario is suboptimal for the goal of processing the ingester-only queries,
but it is considered an acceptable tradeoff against the alternative -
if querier connections were not re-distributed across the query component nodes when the `ingester` node was deleted,
the system would be holding idle querier capacity indefinitely until ingester-only queries were enqueued again.

As soon as the connections which would be partitioned to the `ingester` node become available again,
they will return to working on the ingester-only queries.

Modeling a simplified system again shows that this scenario still improves on the previous state.

If the fast query queue is cleared and deleted before tick 4 and created again after tick 5,
the fast-query queue consumers will have dequeued slow queries at tick 4 and work on them until tick 12.
At tick 12 they return to being dedicated solely to the fast-query queue.

Despite the temporary fast queue starvation, in 64 ticks (16 each for 4 connections), the new system
still dequeues, starts, and completes processing 22 queries (16 fast, 6 slow) -
still 2x more fast queries than the original system in the same time period.

##### Diagram: Temporary Fast Queue Starvation with Querier-Worker Queue Prioritization

```mermaid
---
title: Temporary Fast Queue Starvation with Querier-Worker Queue Prioritization
config:
  gantt:
    displayMode: compact
    numberSectionStyles: 2
  theme: default
---
gantt
    dateFormat ss
    axisFormat %S
    tickInterval 1second

    section consumer-1
        fast        :active, c1-1, 00, 1s
        fast        :active, c1-2, 01, 1s
        fast        :active, c1-3, 02, 1s
        fast        :active, c1-4, 03, 1s
        slow        :done, c1-5, 04, 8s
        fast        :active, c1-6, 12, 1s
        fast        :active, c1-7, 13, 1s
        fast        :active, c1-8, 14, 1s
        fast        :active, c1-9, 15, 1s

    section consumer-2
        fast        :active, c2-1, 00, 1s
        fast        :active, c2-2, 01, 1s
        fast        :active, c2-3, 02, 1s
        fast        :active, c2-4, 03, 1s
        slow        :done, c2-5, 04, 8s
        fast        :active, c2-6, 12, 1s
        fast        :active, c2-7, 13, 1s
        fast        :active, c2-8, 14, 1s
        fast        :active, c2-9, 15, 1s

    section consumer-3
        slow        :done, c3-1, 00, 8s
        slow        :done, c3-2, 08, 8s

    section consumer-4
        slow        :done, c4-1, 00, 8s
        slow        :done, c4-2, 08, 8s

```

### Experimental: Preferred Query Component per Querier-Worker

Set `-query-scheduler.preferred-query-component-enabled=true` to use this algorithm.
It is experimental and disabled by default.
The algorithm of the querier-worker partition above is the queue priority algorithm, `ConsumerWorkerQueuePriorityAlgo`.
The algorithm of this section is the preferred node algorithm, `ConsumerWorkerPreferredNodeAlgo`.
Set `-query-frontend.strong-read-consistency-queue-enabled=true` on the query-scheduler as well to add the `strong-read-consistency` entry, see Strong Read Consistency Entry.

#### Problem: the Worker ID Mapping Changes with the Node Set

The querier-worker partition above maps a worker ID to a position in the order of the query component nodes that exist.
The queue deletes a node when its queue is empty, and adds the node again when a request arrives.
Each deletion and each addition changes the mapping:

- The modulo base changes with the number of nodes.
- A node that the queue adds again goes in at the index of the last dequeue, or at the end of the order.

A fast query component empties its queue often.
So the queue deletes its node and adds it again many times, and the worker IDs that map to it change each time.
A worker that completes a slow request maps to the fast node only when its ID matches the new position.

The `ingester-and-store-gateway` and `unknown` queues can have low request rates.
Their nodes are also deleted and added often, and each change can move the mapping of every worker ID.
The query-frontend puts a request in the `unknown` queue when it does not classify the request path.
Examples are `/api/v1/series`, remote read, exemplar and metadata requests.
[#17184](https://github.com/grafana/mimir/issues/17184) proposes to classify these paths in the query-frontend.
Then fewer requests go to `unknown`, and its node changes less often.

#### Origin: Classes of Service in Networks

The algorithm borrows from class of service in networks.
IEEE 802.1p marks each Ethernet frame with a priority, for example so that a switch puts voice traffic on a VLAN ahead of other traffic.
A Frame Relay circuit has a committed information rate (CIR).
The network also carries traffic above the CIR, up to an excess rate, when it has spare capacity.

| Network                                                    | Query-scheduler with preferred query components                         |
| ---------------------------------------------------------- | ----------------------------------------------------------------------- |
| Traffic class, marked with an IEEE 802.1p priority         | Query component queue dimension                                         |
| Committed information rate (CIR) of a class                | Preferred node of a quarter of the worker IDs                           |
| Traffic above the CIR, when the network has spare capacity | A worker with no request on its preferred node walks to the other nodes |
| Packet drops make TCP senders slow down                    | Querier autoscaling adds workers                                        |

The model differs in these ways:

- A CIR is a rate over time, but the preferred node algorithm commits a number of workers.
  A worker goes back to its preferred node after each request, so the two are close while request times are similar.
- Frame Relay marks traffic above the CIR as discard eligible, and drops it first in congestion.
  The preferred node algorithm drops nothing.
  A worker that walks keeps its request until the request completes.
  So a walk to a slow queue keeps the worker away from its preferred node for a long time.
- On slow links, a large frame delayed the small frames behind it.
  Link fragmentation and interleaving, for example FRF.12 for Frame Relay, split large frames so that voice frames could go between the fragments.
  A worker cannot split a request that it has.
  The query-frontend splits and shards queries before they reach the queue, but a slow query component makes every request to it slow.
- The per-tenant queue limit still rejects requests when the queue of a tenant is full.

#### Algorithm

The worker ID modulo 4 gives each querier-worker connection a preferred node from the preferred node list
`[ingester, store-gateway, ingester-and-store-gateway, unknown]`.
With the strong read consistency entry, the preferred node list has 5 entries and the modulo is 5.
The mapping does not depend on which nodes exist.
The preferred node algorithm also keeps a node when a dequeue empties it.

1. The worker dequeues from its preferred node first.
1. When its preferred node is missing or has no request for the worker, the worker walks over the other nodes.
1. The walk takes the entries of the preferred node list after the preferred one, with wrap.
   It skips a node that the queue has not created yet.
1. For its next request, the worker starts at its preferred node again.

The walk depends only on the preferred node and on the preferred node list.
Workers share no walk state.
Workers with the same preferred node walk in the same order, for any number of connections per querier.

##### Diagram: Query Component Selection with Preferred Nodes

```mermaid
---
title: Query Component Selection with Preferred Nodes
config:
  theme: default
---

graph TB
    ask(["querier-worker asks for a request"])
    preferred["preferred node = preferred node list [WorkerID % length of the preferred node list]"]
    hasRequest{"preferred node exists and has a request for the worker?"}
    walk["walk = the entries of the preferred node list after the preferred node, with wrap"]
    next{"next node in the walk has a request for the worker?"}
    dequeue(["select tenant by global tenant rotation, then dequeue"])
    wait(["no request for the worker"])

    ask --> preferred --> hasRequest
    hasRequest -- yes --> dequeue
    hasRequest -- no --> walk --> next
    next -- yes --> dequeue
    next -- "no, more nodes in the walk" --> next
    next -- "no, walk complete" --> wait
```

##### Example: Worker IDs That Try the Ingester Node First

Assume that the store-gateways are slow.
The worker IDs are those of one querier with 4 connections to this query-scheduler.
The `store-gateway` and `ingester-and-store-gateway` queues have a backlog, and the `unknown` queue is empty.
The `ingester` queue empties and gets new requests many times.

| Nodes that exist with the queue priority algorithm, in node order                  | Worker IDs that try `ingester` first, queue priority algorithm | Worker IDs that try `ingester` first, preferred node algorithm |
| ---------------------------------------------------------------------------------- | -------------------------------------------------------------- | -------------------------------------------------------------- |
| `ingester`, `store-gateway`, `ingester-and-store-gateway`                          | 0, 3                                                           | 0, 3                                                           |
| `store-gateway`, `ingester-and-store-gateway` (the `ingester` queue is empty)      | none                                                           | 0, 3                                                           |
| `store-gateway`, `ingester`, `ingester-and-store-gateway` (`ingester` added again) | 1                                                              | 0, 3                                                           |
| `store-gateway`, `ingester-and-store-gateway`, `ingester` (`ingester` added again) | 2                                                              | 0, 3                                                           |

With preferred query components, worker 0 has `ingester` as its preferred node.
Worker 3 has `unknown` as its preferred node.
That node has no request, so worker 3 walks, and its walk starts at `ingester`.
The preferred node algorithm keeps the `ingester` node while its queue is empty.
When `ingester` gets a new request, the queue adds its node again.
With the queue priority algorithm, the worker IDs that map to it then depend on the index of the last dequeue.
Those workers can hold slow requests for many seconds.

##### Cost of a Dequeue

A check of a missing preferred node is one map lookup.
A check of an empty preferred node is one map lookup, and the tree then returns at the `IsEmpty()` check of the node.
The preferred node algorithm also builds the walk order on each dequeue.
`BenchmarkConsumerWorkerPreferredNodeAlgo_Dequeue` in `pkg/queue/tree` measures the time per dequeue for one worker.
These are the ranges of 6 runs of 200,000 dequeues each, on a 10-core arm64 machine:

| Preferred node                                     | Queue priority algorithm     | Preferred node algorithm               |
| -------------------------------------------------- | ---------------------------- | -------------------------------------- |
| Missing, the queue has no node for it              | 0.27 to 0.29 µs              | 0.53 to 0.76 µs                        |
| Has requests                                       | 0.29 to 0.58 µs              | 0.76 to 0.89 µs                        |
| Holds only tenants of other queriers, 1000 tenants | 114 to 115 µs, finds nothing | 48 to 50 µs, walks and finds a request |

When its preferred node is missing or has requests, the preferred node algorithm takes about 0.3 µs more per dequeue than the queue priority algorithm.
Both times are small next to the time that a querier takes for a request.
With querier shuffle sharding, the costly case is a node that holds only tenants of other queriers.
The tenant algorithm then scans the shared tenant order, so the cost grows with the number of queued tenants.
The queue priority algorithm has that cost too.

The preferred node algorithm keeps a node when a dequeue empties it, so the walk of a worker does not change.
A kept empty node adds one step to each walk that reaches it: the tree enters the node and returns at its `IsEmpty()` check.
That step is not measured.
`Node.IsEmpty()` checks only the node itself.
So the tree reports empty when every node of the first layer is empty.
The tenant algorithm deletes a tenant node when a dequeue empties it.
So a node of the first layer is empty exactly when it has no tenant node.
The dispatch loop in `pkg/queue/queue.go` runs while the tree is not empty.
The queue priority algorithm still deletes empty nodes, because its mapping depends on the nodes that exist.

#### Worker Connections per Query-Scheduler

Each querier opens at least 4 connections to each query-scheduler.
So each query component is the preferred node of at least 1 worker of each querier.
The querier opens `max(-querier.max-concurrent, 4 × query-schedulers in use) / query-schedulers in use` connections to each query-scheduler in use.
When the division has a remainder, some query-schedulers get one more connection.
A query-scheduler that is not in use gets 4 connections.

| `-querier.max-concurrent` | 1 query-scheduler in use | 2 in use | 3 in use   | 4 in use |
| ------------------------- | ------------------------ | -------- | ---------- | -------- |
| 8                         | 8                        | 4        | 4          | 4        |
| 12                        | 12                       | 6        | 4          | 4        |
| 16                        | 16                       | 8        | 6, 5 and 5 | 4        |

More connections give more workers that prefer a query component, in the order of the preferred node list.
With 6 connections, 2 workers prefer `ingester` and 2 prefer `store-gateway`, see Workers per Querier.

4 or more contiguous worker IDs, or 5 or more with the strong read consistency entry, give each query component a worker that prefers it.
With preferred query components, the worker IDs of a querier stay contiguous from 0:

- The querier changes its number of connections when the query-schedulers in use change.
  To lower the number, it closes its oldest connections first.
  The querier starts its connections in parallel, so they can register with the query-scheduler in any order.
  So the oldest connections do not always have the lowest worker IDs.
- When a connection closes, the query-scheduler moves another connection of that querier to its worker ID.
  The moved connection is the one with the highest worker ID.
  The moved connection then prefers the query component of its new worker ID.
- A new connection takes the next worker ID.

For example, with the preferred node list of 4 entries, a querier goes from 6 to 4 connections.
It closes the connection with worker ID 1, then the connection with worker ID 3.
The query-scheduler moves the connection with worker ID 5 to worker ID 1, then the connection with worker ID 4 to worker ID 3.
The querier keeps 4 connections with the worker IDs 0 to 3, so each query component has a worker that prefers it.
Without the move, the querier keeps the worker IDs 0, 2, 4 and 5, which map to `ingester` twice, `ingester-and-store-gateway` and `store-gateway`.
So `unknown` gets workers only from walks.

The query-scheduler moves connections only with preferred query components.
Without them, a new connection of the querier takes the lowest free worker ID.

Workers that prefer each query component:

| Connections of one querier to a query-scheduler | `ingester` | `store-gateway` | `ingester-and-store-gateway` | `unknown` |
| ----------------------------------------------- | ---------- | --------------- | ---------------------------- | --------- |
| 4                                               | 1          | 1               | 1                            | 1         |
| 6                                               | 2          | 2               | 1                            | 1         |
| 8                                               | 2          | 2               | 2                            | 2         |

A query component that fewer workers prefer depends more on walks.
A query component that no worker prefers gets requests only from walks, so it can starve while the other queues have a backlog.

With preferred query components, the `cortex_query_scheduler_connected_querier_clients` metric has a `preferred_query_component` label.
The label is the preferred query component of the connections.

With preferred query components, the `cortex_query_scheduler_query_component_queue_dequeues_total` metric has 2 more labels:

- `preferred_query_component` is the preferred query component of the worker.
- `walks` is the number of walk steps before the worker dequeues the request.
  It is `0` for a dequeue from the queue of its preferred query component.
  It is `1` for a dequeue from the first queue of the walk, and so on.
  A queue that does not exist still counts as a step.
  For the workers 0 to N-1 of a querier, it is `(index of query_component - index of preferred_query_component + N) % N` in the preferred node list.

Without preferred query components, both labels are empty.
With preferred query components, `cortex_query_scheduler_query_component_queue_deletions_total` stays at 0, because the queue keeps the nodes.

#### Strong Read Consistency Entry

With `-query-frontend.strong-read-consistency-queue-enabled`, the query-frontend sends some strong read consistency requests with the `strong-read-consistency` queue dimension.
With the preferred node list of 4 entries, the query-scheduler files these requests under `unknown`, see Caveats.
A querier with `-querier.strong-read-consistency-queue-enabled` opens at least 5 connections to each query-scheduler, and its worker 4 maps to `ingester`.

The query-scheduler also reads `-query-frontend.strong-read-consistency-queue-enabled`.
With preferred query components, this flag puts `strong-read-consistency` before `unknown` in the preferred node list:
`[ingester, store-gateway, ingester-and-store-gateway, strong-read-consistency, unknown]`.
The worker ID modulo 5 then selects the preferred node.

The entry goes before `unknown` because of the walk start.
The `unknown` queue is often empty.
Assume that `unknown` has no request for worker 4.
The walk of worker 4 then starts at the entry after `unknown`, with wrap, which is `ingester`.
With `strong-read-consistency` after `unknown`, worker 3 has `unknown` as its preferred node.
Its walk then starts at `strong-read-consistency`.

Workers that prefer each query component, with the strong read consistency entry:

| Connections of one querier to a query-scheduler | `ingester` | `store-gateway` | `ingester-and-store-gateway` | `strong-read-consistency` | `unknown` |
| ----------------------------------------------- | ---------- | --------------- | ---------------------------- | ------------------------- | --------- |
| 4                                               | 1          | 1               | 1                            | 1                         | 0         |
| 5                                               | 1          | 1               | 1                            | 1                         | 1         |
| 6                                               | 2          | 1               | 1                            | 1                         | 1         |
| 8                                               | 2          | 2               | 2                            | 1                         | 1         |

Enable the flags in this order:

1. `-querier.strong-read-consistency-queue-enabled` on every querier.
   Each querier then opens at least 5 connections to each query-scheduler.
   After step 2, a querier with 4 connections has no worker that prefers `unknown`.
1. `-query-frontend.strong-read-consistency-queue-enabled` on every query-scheduler.
   Before the next step, the `strong-read-consistency` queue gets no requests, so worker 3 always walks.
1. `-query-frontend.strong-read-consistency-queue-enabled` on every query-frontend.
   If this step comes before step 2 while preferred query components are on, the query-scheduler files strong read consistency requests under `unknown`.
   When ingesters lag, these requests then delay the `unknown` requests.

The Helm chart renders one configuration file for all components.
When that file sets `frontend.strong_read_consistency_queue_enabled`, the query-schedulers and the query-frontends get it in the same rollout.
During that rollout, a query-scheduler without the entry files strong read consistency requests under `unknown`.
A query-scheduler with the entry and no strong read consistency requests lets worker 3 walk.

If the query-frontend flag is already on for the query-frontends, do step 1 first.
Then enable `-query-scheduler.preferred-query-component-enabled` and `-query-frontend.strong-read-consistency-queue-enabled` together on every query-scheduler.

To roll back, disable the flags in the reverse order:

1. `-query-frontend.strong-read-consistency-queue-enabled` on every query-frontend.
   The query-frontends then send strong read consistency requests to the queue of their query component.
   The requests in the `strong-read-consistency` queue stay there until workers dequeue them.
1. `-query-frontend.strong-read-consistency-queue-enabled` on every query-scheduler.
   If this step comes before step 1, the query-scheduler files strong read consistency requests under `unknown`.
1. Optional: `-querier.strong-read-consistency-queue-enabled` on every querier.
   If this step comes before step 2, a querier with 4 connections has no worker that prefers `unknown`.

To roll back preferred query components, disable `-query-scheduler.preferred-query-component-enabled` on every query-scheduler.
The query-scheduler then uses the queue priority algorithm.
That algorithm needs 5 connections from each querier when the `strong-read-consistency` node can exist.

#### Simulation

The simulation runs the real `Queue` code with fake time (`testing/synctest`).
Requests for each query component arrive as a Poisson process.
Each querier has 4 workers.
The values below are for this simulation only.
The test `TestQueueSimulation_PreferredQueueDimensions` in `pkg/queue/queue_simulation_test.go` runs the simulation when the environment variable `MIMIR_QUEUE_SIMULATION` is `true`.
Set `MIMIR_QUEUE_SIMULATION_SEEDS=10` for 10 runs, and `MIMIR_QUEUE_SIMULATION_QUERIERS=64` for 256 workers.

| Query component              | Requests per second | Normal request time      | Slow request time   |
| ---------------------------- | ------------------- | ------------------------ | ------------------- |
| `ingester`                   | 800                 | exponential, mean 50 ms  | uniform, 10 to 40 s |
| `store-gateway`              | 40                  | exponential, mean 200 ms | uniform, 10 to 40 s |
| `ingester-and-store-gateway` | 20                  | exponential, mean 200 ms | uniform, 10 to 40 s |
| `unknown`                    | 5                   | exponential, mean 100 ms | uniform, 10 to 40 s |

Requests arrive for 120 s of fake time.
The run then continues until the workers serve every request.
The results ignore the requests of the first 30 s.
Each value is the mean of 10 runs with different seeds.
The results of the queue priority algorithm vary more from run to run than the results of the preferred node algorithm.
Arrivals do not slow down when a queue grows.
So a slow queue grows for the whole run, and the tables show `backlog` for its wait.
In production, querier autoscaling adds workers, the fast queues drain, and the free workers then help to burn down the slow queue.
Slow queries can also stop, for example when they complete, time out or the client cancels them.
The simulation does not model either effect.

Mean queue wait with 128 workers.
I is `ingester`, SG is `store-gateway`, I+SG is `ingester-and-store-gateway` and U is `unknown`.

| Slow queues    | Queue priority, I | Queue priority, SG | Queue priority, I+SG | Queue priority, U | Preferred, I | Preferred, SG | Preferred, I+SG | Preferred, U |
| -------------- | ----------------- | ------------------ | -------------------- | ----------------- | ------------ | ------------- | --------------- | ------------ |
| I and I+SG     | backlog           | 6.24 s             | backlog              | 0.40 s            | backlog      | 0.99 s        | backlog         | 0.79 s       |
| SG and I+SG    | 16.1 s            | backlog            | backlog              | 0.52 s            | 1.76 s       | backlog       | backlog         | 0.003 s      |
| I, SG and I+SG | backlog           | backlog            | backlog              | 0.79 s            | backlog      | backlog       | backlog         | 0.72 s       |
| I+SG only      | 12.8 s            | 2.35 s             | backlog              | 0.08 s            | 1.19 s       | 1.04 s        | backlog         | 0.002 s      |
| U only         | 15.0 s            | 2.01 s             | 1.03 s               | backlog           | 21.1 s       | 0.54 s        | 0.82 s          | backlog      |

Queue wait of the fast query component that each case puts at risk.
The range of the run means is in brackets.

| Slow queues | Wait of | Workers | Queue priority, mean  | Queue priority, p99 | Preferred, mean       | Preferred, p99 |
| ----------- | ------- | ------- | --------------------- | ------------------- | --------------------- | -------------- |
| I and I+SG  | SG      | 128     | 6.24 s (2.60 to 22.7) | 14.6 s              | 0.99 s (0.56 to 1.94) | 3.05 s         |
| I and I+SG  | SG      | 256     | 2.73 s (1.04 to 5.09) | 8.52 s              | 0.48 s (0.41 to 0.62) | 1.80 s         |
| SG and I+SG | I       | 128     | 16.1 s (9.91 to 23.7) | 28.6 s              | 1.76 s (0.68 to 3.30) | 5.92 s         |
| SG and I+SG | I       | 256     | 8.23 s (3.38 to 20.4) | 17.1 s              | 0.29 s (0.20 to 0.57) | 1.03 s         |
| I+SG only   | I       | 128     | 12.8 s (7.76 to 18.4) | 15.0 s              | 1.19 s (0.53 to 2.20) | 4.36 s         |
| I+SG only   | I       | 256     | 3.08 s (1.50 to 4.56) | 8.08 s              | 0.13 s (0.10 to 0.18) | 0.63 s         |
| U only      | I       | 128     | 15.0 s (12.1 to 19.1) | 18.7 s              | 21.1 s (18.1 to 22.9) | 32.0 s         |
| U only      | I       | 256     | 0 s                   | 0 s                 | 0 s                   | 0 s            |

Requests served from 30 s to 120 s with 128 workers, mean of 10 runs:

| Slow queues    | Slow requests, queue priority | Slow requests, preferred | Fast requests, queue priority | Fast requests, preferred |
| -------------- | ----------------------------- | ------------------------ | ----------------------------- | ------------------------ |
| I and I+SG     | 445                           | 438                      | 4094                          | 4096                     |
| SG and I+SG    | 350                           | 322                      | 63545                         | 77199                    |
| I, SG and I+SG | 464                           | 465                      | 452                           | 448                      |
| I+SG only      | 279                           | 294                      | 78867                         | 79419                    |
| U only         | 281                           | 298                      | 67326                         | 61029                    |

Slow requests served per slow queue, for the cases with 2 or 3 slow queues:

| Slow queues    | Requests of                  | Queue priority | Preferred |
| -------------- | ---------------------------- | -------------- | --------- |
| I and I+SG     | `ingester`                   | 249            | 231       |
| I and I+SG     | `ingester-and-store-gateway` | 196            | 208       |
| SG and I+SG    | `store-gateway`              | 190            | 202       |
| SG and I+SG    | `ingester-and-store-gateway` | 159            | 120       |
| I, SG and I+SG | `ingester`                   | 177            | 230       |
| I, SG and I+SG | `store-gateway`              | 146            | 118       |
| I, SG and I+SG | `ingester-and-store-gateway` | 142            | 116       |

The `store-gateway` needs few workers: 40 requests per second at 200 ms keep about 8 workers busy.
A quarter of the workers have `store-gateway` as their preferred node.
So the order of the walk has little effect on the `store-gateway` wait.
The `ingester` needs about 40 busy workers.
With 128 workers, that is more than its quarter, so it also needs the workers that walk to it.

When only the `unknown` queue is slow, the walks of the workers that prefer `store-gateway` or `ingester-and-store-gateway` reach `unknown` before `ingester`.
Worker 1 prefers `store-gateway`. Its walk is `ingester-and-store-gateway`, `unknown`, then `ingester`.
Worker 2 prefers `ingester-and-store-gateway`. Its walk is `unknown`, `ingester`, then `store-gateway`.
During the `unknown` backlog, only the workers that prefer `ingester` serve the `ingester` queue.
With 128 workers, that is 32 workers, and the `ingester` needs about 40.
So the `ingester` wait is longer than with the queue priority algorithm, and the `ingester` queue grows for the whole run.
When only `ingester-and-store-gateway` is slow, worker 3 walks to `ingester` first.
Then half of the workers serve `ingester`, and its wait is shorter than with the queue priority algorithm.
With 256 workers, the `ingester` needs less than its quarter.
In each case, the preferred node algorithm then gives the fast query component at risk an equal or shorter wait.
When `ingester` and `ingester-and-store-gateway` are slow, the `unknown` wait is longer with the preferred node algorithm.
Querier autoscaling adds these workers, see Querier Autoscaling.
A growing `ingester` queue also drives querier autoscaling.
The Mimir jsonnet scales queriers on `cortex_query_scheduler_inflight_requests`, which counts the queued requests and the requests in processing.

With `store-gateway` and `ingester-and-store-gateway` slow, more workers stay on the fast queues.
The preferred node algorithm then serves more fast requests in place of slow requests.
With only `unknown` slow, it serves fewer fast requests, because the `ingester` queue grows.
For each case, the slow totals of the two algorithms are inside the range of the runs.
The preferred node algorithm also splits the slow requests over the slow queues in another way.
For example, with `store-gateway` and `ingester-and-store-gateway` slow, it serves more `store-gateway` requests and fewer `ingester-and-store-gateway` requests.

Across query components, neither algorithm serves requests in enqueue order.
A later request can go ahead of an earlier request to another query component.
This happens when the next free worker tries the later request's query component first.
With preferred query components, that worker prefers that query component, or walks to it first.

##### Workers per Querier

The regression depends on how many workers have `ingester` as their preferred node.
With 5 workers per querier, workers 0 and 4 have `ingester` as their preferred node.
With 6, workers 0 and 4 have `ingester`, and workers 1 and 5 have `store-gateway`.
With 8 and 12, a quarter of the workers prefer each query component, as with 4.
Set `MIMIR_QUEUE_SIMULATION_WORKERS_PER_QUERIER=5` and `MIMIR_QUEUE_SIMULATION_QUERIERS=26` for 130 workers.
Set `MIMIR_QUEUE_SIMULATION_WORKERS_PER_QUERIER=6` and `MIMIR_QUEUE_SIMULATION_QUERIERS=21` for 126 workers.
Set `MIMIR_QUEUE_SIMULATION_WORKERS_PER_QUERIER=8` and `MIMIR_QUEUE_SIMULATION_QUERIERS=16` for 128 workers.
Set `MIMIR_QUEUE_SIMULATION_WORKERS_PER_QUERIER=12` and `MIMIR_QUEUE_SIMULATION_QUERIERS=11` for 132 workers.

`ingester` queue wait with 126 to 132 workers, mean of 10 runs, range of the run means in brackets:

| Slow queues | Workers per querier | Queue priority        | Preferred             |
| ----------- | ------------------- | --------------------- | --------------------- |
| I+SG only   | 4                   | 12.8 s (7.76 to 18.4) | 1.19 s (0.53 to 2.20) |
| I+SG only   | 5                   | 19.4 s (14.5 to 24.2) | 0.33 s (0.13 to 0.73) |
| I+SG only   | 6                   | 38.2 s (34.4 to 41.0) | 0.98 s (0.41 to 1.41) |
| I+SG only   | 8                   | 45.2 s (40.2 to 55.7) | 0.91 s (0.38 to 2.25) |
| I+SG only   | 12                  | 66.6 s (58.2 to 71.9) | 0.96 s (0.45 to 1.35) |
| U only      | 4                   | 15.0 s (12.1 to 19.1) | 21.1 s (18.1 to 22.9) |
| U only      | 5                   | 15.5 s (10.4 to 19.5) | 1.08 s (0.67 to 1.53) |
| U only      | 6                   | 28.1 s (24.7 to 30.8) | 5.65 s (3.68 to 7.92) |
| U only      | 8                   | 39.0 s (34.7 to 45.3) | 21.1 s (18.8 to 24.8) |
| U only      | 12                  | 50.5 s (44.0 to 56.1) | 18.5 s (16.0 to 20.9) |

With 8 and 12 workers per querier and only `unknown` slow, the `ingester` queue grows in most runs, as with 4.
The queue priority algorithm gives a longer `ingester` wait there.

With 6 workers per querier, 1 worker of 6 prefers `unknown`.
When `ingester`, `store-gateway` and `ingester-and-store-gateway` are all slow, the `unknown` wait is then 1.06 s (0.83 to 1.41).
With the queue priority algorithm, it is 1.01 s (0.83 to 1.48).

##### Querier Autoscaling

Set `MIMIR_QUEUE_SIMULATION_SCALE_TO_QUERIERS=64` to start 32 more queriers at 60 s, as querier autoscaling does.
`MIMIR_QUEUE_SIMULATION_SCALE_AT_SECONDS` sets the time.
These runs last 180 s, with `MIMIR_QUEUE_SIMULATION_HORIZON_SECONDS=180`.
The simulation logs the mean queue wait by 10 s window of arrival time.

The table gives the queue wait of the fast query component that each case puts at risk, by arrival time.
The runs start with 128 workers and have 256 workers from 60 s.
The values are the mean of 5 runs:

| Slow queues    | Wait of | Queue priority, 30 to 60 s | Queue priority, 60 to 90 s | Queue priority, 90 to 120 s | Queue priority, 150 to 180 s | Preferred, 30 to 60 s | Preferred, 60 to 90 s | Preferred, 90 to 120 s | Preferred, 150 to 180 s |
| -------------- | ------- | -------------------------- | -------------------------- | --------------------------- | ---------------------------- | --------------------- | --------------------- | ---------------------- | ----------------------- |
| SG and I+SG    | I       | 6.78 s                     | 7.62 s                     | 9.61 s                      | 7.79 s                       | 2.20 s                | 0.75 s                | 0.36 s                 | 0.25 s                  |
| I and I+SG     | SG      | 7.00 s                     | 1.67 s                     | 2.04 s                      | 3.18 s                       | 1.39 s                | 0.44 s                | 0.34 s                 | 0.31 s                  |
| I, SG and I+SG | U       | 0.85 s                     | 0.47 s                     | 0.38 s                      | 0.47 s                       | 0.83 s                | 0.61 s                | 0.36 s                 | 0.42 s                  |
| I+SG only      | I       | 12.1 s                     | 5.84 s                     | 3.29 s                      | 0.88 s                       | 1.41 s                | 0.33 s                | 0.11 s                 | 0.15 s                  |
| U only         | I       | 10.0 s                     | 1.00 s                     | 0 s                         | 0 s                          | 11.0 s                | 1.58 s                | 0 s                    | 0 s                     |

After the scale-up, the preferred node algorithm drains the fast queue faster when the store-gateways, the ingesters or only `ingester-and-store-gateway` are slow.
When `ingester`, `store-gateway` and `ingester-and-store-gateway` are all slow, both algorithms give about the same `unknown` wait.
When only `unknown` is slow, the queue priority algorithm drains the `ingester` queue faster.
With the queue priority algorithm and slow store-gateways, the `ingester` wait stays above 6 s until the end of the run.

In the `flood` scenario, every arrival rate is 3 times higher from 30 s for 30 s, and no request is slow.
With 128 workers, the `ingester` wait was 3.05 s at the mean and 7.58 s at p99 with both algorithms.
With 256 workers, no request waited.
The simulation does not use querier shuffle sharding.
Without it, both algorithms keep every worker busy while any queue has work.
So a flood with no slow query component gives the same wait.

The unit test `TestQueue_PreferredQueueDimensions_FastQueueWaitWhileOtherQueryComponentIsSlow` runs a small version of both cases.
It logs the mean wait of the fast query component for both algorithms.
It does not compare them, because the means change from run to run.

#### Alternatives Considered

- **One walk position for all workers.**
  The position moved past each node that a walk dequeued from.
  So a worker that walked from the fast node often went to a slow node.
  A prototype of this walk is not in the repository.
  In the unit test with 2 nodes, the prototype made the fast queue wait 3 to 5 times longer than the queue priority algorithm.
- **One walk cursor per worker.**
  The cursor moved past each node that the worker walked to, so the worker took one request from each node in turn.
  That gives each node an equal number of requests.
  It does not give each node an equal time.
  A worker that takes one 50 ms request and then one 25 s request spends almost all its time on the slow node.
  A prototype of this walk is not in the repository.
  The simulation used slow store-gateways and 128 workers.
  There, the mean `ingester` wait of the prototype was about 2 times that of the queue priority algorithm.
- **A walk that always tries `ingester` first.**
  This gives the most workers to the `ingester` when the store-gateways are slow.
  When the ingesters are slow, every worker that walks goes to the slow `ingester` first.
  The `ingester-and-store-gateway` queue then gets only the workers that have it as their preferred node.

#### Caveats

- The walk order depends only on the preferred node.
  So all workers with the same preferred node walk to the same queue first.
  The workers that prefer `store-gateway` or `ingester-and-store-gateway` reach `unknown` before `ingester`.
  When only `unknown` is slow, the `ingester` wait is then longer, see Simulation.
  With the strong read consistency entry, the workers that prefer `ingester-and-store-gateway` walk to `strong-read-consistency` first.
  Its effect during a strong read consistency stall is not measured.
- A worker still leaves its preferred node when that node has no request at the time of the dequeue.
  The worker can then hold a slow request for a long time.
  The preferred node algorithm makes the worker go back to its preferred node after that request.
  It does not keep the worker on the node.
- With querier shuffle sharding, a node can hold only tenants of other queriers.
  The queue priority algorithm then dequeues nothing for the worker, even when another node has a request for its querier.
  The preferred node algorithm walks to the other nodes.
  So with shuffle sharding, the preferred node algorithm also keeps more workers busy.
  The simulation does not measure this.
- The query-scheduler files a queue dimension outside the preferred node list under `unknown`, so every node is in the list.
  Without the strong read consistency entry, `strong-read-consistency` is such a queue dimension.
  When ingesters lag, these requests then delay the `unknown` requests.
  The dequeue and node deletion counters count these requests under `unknown`.
  `cortex_query_scheduler_queue_duration_seconds` and `cortex_query_scheduler_querier_inflight_requests` count them as strong read consistency requests.
- With ingest storage, a request with strong read consistency waits in the ingester.
  The ingester waits until it consumes up to the offsets in the request, or up to the last produced offset.
  Then it runs the request.
  The ingester does this in `enforceReadConsistency` in `pkg/ingester/ingester_query.go`.
  Without `-query-frontend.strong-read-consistency-queue-enabled`, the query-frontend picks the queue dimension from the request path and time range only.
  So these requests are in the `ingester`, `ingester-and-store-gateway` and `unknown` queues.
  When ingesters lag, slow strong-consistency requests and fast eventual requests are in the same queues, and the preferred node algorithm does not separate them.
  The `store-gateway` queue keeps the workers that prefer it.
  With the flag, the query-frontend gives some requests with strong read consistency the `strong-read-consistency` queue dimension.
  These are range, instant, query cost, label names, label values and MQE remote execution requests.
  A request that reads only store-gateways stays in the `store-gateway` queue.
  Other requests with strong read consistency stay in their query component queue.
  For example, series requests and remote read requests are in the `unknown` queue.
  The strong read consistency entry gives the `strong-read-consistency` queue workers that prefer it, see Strong Read Consistency Entry.

### Benchmarks and Simulation

Solutions 1 and 2 were tested using both Go benchmarks and simulation in a live Mimir cluster.

The measure of comparison is the time spent in queue by the queries for the non-degraded query component.
All test scenarios slowed down the store-gateway queries and measured the time spent in queue by ingester-only queries.

#### Simulation in a Live Cluster with Load Generation

A 60-minute simulation was run with the following parameters:

- 10k queries per second, split 50 / 50 between ingesters and store-gateways
- 10-second artificial slowdown in the store-gateways created with a sleep in the `Series` method
- start at 19:05
- complete at 20:05
- scheduler restarted to enable the new queue selection algorithm at the midpoint, 19:35

Before 19:35, the queue latency for ingester-only queries approached that of the store-gateway queries.

As the queue backed up, both queries for all query components had:

- 99th percentile time in queue near 2 minutes
- 50th percentile time in queue over 1 minute

After the Solution 2 configuration was enabled at 19:35, ingester-only queries were able to be dequeued and processed
independently of the store-gateway queries, and queue latency for the ingester-only queries dropped significantly.

While queue latency for store-gateway queries remained steadily high, ingester-only queries had:

- 99th percentile time in queue around 2 seconds
- 50th percentile time in queue around 200 ms

The Mimir / Reads dashboard sections for the Query Scheduler illustrate the impact of Solution 2:

![image Live Simulation](./images/request-queue-design-live-simulation.png)

#### Benchmarks with Go Tests

A unit-test-based benchmark `TestMultiDimensionalQueueAlgorithmSlowConsumerEffects` was created
for more controlled simulation and comparison of the Solutions 1 and 2.

The unit test approach allows for benchmarking of:

- single-tenant and multi-tenant scenarios
- varying distributions of requests between fast and slow query components
- tenant-querier shuffle sharding

The benchmark results showed that Solution 2 massively outperformed Solution 1.

Improvements for queue latency for the ingester-only queries range
from around 5x improvement for scenarios with lower percentages of slow queries to the store-gateways,
up to over 40x improvement for scenarios with high percentages of slow queries to the store-gateways.

##### Sample Benchmark Results

Results for the test scenarios are shown twice, once by query component and once by tenant ID.
The `tenant-querier -> query component round-robin tree` is Solution 1
and the `worker-queue prioritization -> tenant-querier tree` Solution 2.

```text
Results by query component:
tree: tenant-querier -> query component round-robin tree, 1 tenant, 10pct slow queries: seconds in queue: [ingester: mean: 0.1046 stddev: 0.02 store-gateway: mean: 0.0079 stddev: 0.02]
tree: worker-queue prioritization -> tenant-querier tree, 1 tenant, 10pct slow queries: seconds in queue: [ingester: mean: 0.0194 stddev: 0.01 store-gateway: mean: 0.0271 stddev: 0.04]
tree: tenant-querier -> query component round-robin tree, 1 tenant, 25pct slow queries: seconds in queue: [ingester: mean: 0.2738 stddev: 0.08 store-gateway: mean: 0.1084 stddev: 0.09]
tree: worker-queue prioritization -> tenant-querier tree, 1 tenant, 25pct slow queries: seconds in queue: [ingester: mean: 0.0159 stddev: 0.01 store-gateway: mean: 0.1177 stddev: 0.09]
tree: tenant-querier -> query component round-robin tree, 1 tenant, 50pct slow queries: seconds in queue: [ingester: mean: 0.3894 stddev: 0.18 store-gateway: mean: 0.2471 stddev: 0.17]
tree: worker-queue prioritization -> tenant-querier tree, 1 tenant, 50pct slow queries: seconds in queue: [ingester: mean: 0.0118 stddev: 0.01 store-gateway: mean: 0.2530 stddev: 0.17]
tree: tenant-querier -> query component round-robin tree, 1 tenant, 75pct slow queries: seconds in queue: [ingester: mean: 0.2608 stddev: 0.18 store-gateway: mean: 0.3999 stddev: 0.26]
tree: worker-queue prioritization -> tenant-querier tree, 1 tenant, 75pct slow queries: seconds in queue: [ingester: mean: 0.0053 stddev: 0.00 store-gateway: mean: 0.4056 stddev: 0.26]
tree: tenant-querier -> query component round-robin tree, 1 tenant, 90pct slow queries: seconds in queue: [ingester: mean: 0.0780 stddev: 0.07 store-gateway: mean: 0.4917 stddev: 0.31]
tree: worker-queue prioritization -> tenant-querier tree, 1 tenant, 90pct slow queries: seconds in queue: [ingester: mean: 0.0026 stddev: 0.00 store-gateway: mean: 0.4929 stddev: 0.31]
tree: tenant-querier -> query component round-robin tree, 2 tenants, first with 10pct slow queries, second with 90pct slow queries: seconds in queue: [ingester: mean: 0.1099 stddev: 0.04 store-gateway: mean: 0.2333 stddev: 0.17]
tree: worker-queue prioritization -> tenant-querier tree, 2 tenants, first with 10pct slow queries, second with 90pct slow queries: seconds in queue: [ingester: mean: 0.0114 stddev: 0.00 store-gateway: mean: 0.2644 stddev: 0.18]
tree: tenant-querier -> query component round-robin tree, 2 tenants, first with 25pct slow queries, second with 75pct slow queries: seconds in queue: [ingester: mean: 0.2402 stddev: 0.10 store-gateway: mean: 0.2277 stddev: 0.16]
tree: worker-queue prioritization -> tenant-querier tree, 2 tenants, first with 25pct slow queries, second with 75pct slow queries: seconds in queue: [ingester: mean: 0.0101 stddev: 0.00 store-gateway: mean: 0.2447 stddev: 0.17]
tree: tenant-querier -> query component round-robin tree, 2 tenants, first with 50pct slow queries, second with 50pct slow queries: seconds in queue: [ingester: mean: 0.3586 stddev: 0.18 store-gateway: mean: 0.2149 stddev: 0.15]
tree: worker-queue prioritization -> tenant-querier tree, 2 tenants, first with 50pct slow queries, second with 50pct slow queries: seconds in queue: [ingester: mean: 0.0106 stddev: 0.01 store-gateway: mean: 0.2113 stddev: 0.15]

Results for ingester-only queries by tenant ID:
tree: tenant-querier -> query component round-robin tree, 1 tenant, 10pct slow queries: seconds in queue:[tenant-0: mean: 0.1046 stddev: 0.02]
tree: worker-queue prioritization -> tenant-querier tree, 1 tenant, 10pct slow queries: seconds in queue:[tenant-0: mean: 0.0194 stddev: 0.01]
tree: tenant-querier -> query component round-robin tree, 1 tenant, 25pct slow queries: seconds in queue:[tenant-0: mean: 0.2738 stddev: 0.08]
tree: worker-queue prioritization -> tenant-querier tree, 1 tenant, 25pct slow queries: seconds in queue:[tenant-0: mean: 0.0159 stddev: 0.01]
tree: tenant-querier -> query component round-robin tree, 1 tenant, 50pct slow queries: seconds in queue:[tenant-0: mean: 0.3894 stddev: 0.18]
tree: worker-queue prioritization -> tenant-querier tree, 1 tenant, 50pct slow queries: seconds in queue:[tenant-0: mean: 0.0118 stddev: 0.01]
tree: tenant-querier -> query component round-robin tree, 1 tenant, 75pct slow queries: seconds in queue:[tenant-0: mean: 0.2608 stddev: 0.18]
tree: worker-queue prioritization -> tenant-querier tree, 1 tenant, 75pct slow queries: seconds in queue:[tenant-0: mean: 0.0053 stddev: 0.00]
tree: tenant-querier -> query component round-robin tree, 1 tenant, 90pct slow queries: seconds in queue:[tenant-0: mean: 0.0780 stddev: 0.07]
tree: worker-queue prioritization -> tenant-querier tree, 1 tenant, 90pct slow queries: seconds in queue:[tenant-0: mean: 0.0026 stddev: 0.00]
tree: tenant-querier -> query component round-robin tree, 2 tenants, first with 10pct slow queries, second with 90pct slow queries: seconds in queue:[tenant-0: mean: 0.1183 stddev: 0.02 tenant-1: mean: 0.0415 stddev: 0.05]
tree: worker-queue prioritization -> tenant-querier tree, 2 tenants, first with 10pct slow queries, second with 90pct slow queries: seconds in queue:[tenant-0: mean: 0.0123 stddev: 0.00 tenant-1: mean: 0.0040 stddev: 0.00]
tree: tenant-querier -> query component round-robin tree, 2 tenants, first with 25pct slow queries, second with 75pct slow queries: seconds in queue:[tenant-0: mean: 0.2639 stddev: 0.08 tenant-1: mean: 0.1662 stddev: 0.12]
tree: worker-queue prioritization -> tenant-querier tree, 2 tenants, first with 25pct slow queries, second with 75pct slow queries: seconds in queue:[tenant-0: mean: 0.0118 stddev: 0.00 tenant-1: mean: 0.0047 stddev: 0.00]
tree: tenant-querier -> query component round-robin tree, 2 tenants, first with 50pct slow queries, second with 50pct slow queries: seconds in queue:[tenant-0: mean: 0.3724 stddev: 0.17 tenant-1: mean: 0.3452 stddev: 0.19]
tree: worker-queue prioritization -> tenant-querier tree, 2 tenants, first with 50pct slow queries, second with 50pct slow queries: seconds in queue:[tenant-0: mean: 0.0104 stddev: 0.01 tenant-1: mean: 0.0109 stddev: 0.00]

```
