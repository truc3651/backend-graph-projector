## What This Service Does

The `backend-graph-projector` service bridges PostgreSQL and Neo4j. The primary data store is PostgreSQL, managed by `backend-users`. Neo4j holds a graph projection used for relationship queries (friends-of-friends, mutual followers, recommendation traversals). Because we cannot achieve atomicity across two different databases in a single transaction, we use Kafka as an intermediary: `backend-users` writes to PostgreSQL, Debezium captures changes from PostgreSQL's WAL and publishes them as CDC events to Kafka topics, and `graph-projector` consumes those events and applies them to Neo4j.

This document explains every major design decision — the reasoning, the trade-offs we considered, and why we chose what we chose.

Outbox pattern (accept friend request -> write to postgresl -> cdc publish to kafka)

---

## Decision 1: Accept Head-of-Line Blocking When a CDC Event Fails

### The Problem

CDC events must be applied to Neo4j in the same order they occurred in PostgreSQL. If event A is "create user Alice" and event B is "create friendship between Alice and Bob," processing B before A would either fail. So ordering matters.

But what happens when a single event permanently fails? We have two options: send it to a DLQ and continue processing or block and wait for human intervention.

### Why Not DLQ

If we move the failed event to a DLQ and continue, every subsequent event processes against a graph state that's missing the failed event's mutation. Worse, to replay the DLQ later, we'd need to figure out where the replayed event fits relative to the events that already succeeded — effectively building a mini event-sourcing reconciliation system. That's significant complexity for a failure mode that almost never happens.

### Why Blocking Is Acceptable

CDC event failures are genuinely rare. By the time an event reaches the consumer, the underlying data has already passed through the application's validation layer and PostgreSQL constraints. The Cypher queries themselves are structurally simple — `MERGE` and `DELETE` operations that are hard to make fail against valid data. The realistic failure modes are:

1. **Neo4j temporarily unavailable** — transient, self-heals, retries handle this.
2. **Schema constraint violation from a bug** — requires human investigation regardless of DLQ or blocking.

### How We Detect It

When the consumer blocks, the Kafka consumer offset stops advancing. Our CloudWatch alarm on `MaxOffsetLag` fires after 3 consecutive 60-second evaluation periods where lag exceeds the threshold. This gives us a ~3-minute detection window from when the consumer stops progressing.

### What Operators Do When Alerted

1. Check application logs for the full stack trace of the failing event
2. Inspect the message in Kafka at the reported offset to understand the data
3. Fix the root cause
4. Re-run pipeline to restart pods

---

## Decision 2: Deploy as a Kubernetes StatefulSet with Partition Pinning

### The Problem

Kafka topics have partitions, and we need to decide how consumers map to partitions. The default Kafka approach is consumer group rebalancing: consumers subscribe to topics, and Kafka's group coordinator dynamically assigns partitions to consumers. If a consumer dies, the coordinator reassigns its partitions to surviving consumers.

### Why Rebalancing Is Harmful Here

Consider this scenario with rebalancing: pod-0 hits a poison message on partition 0, exhausts retries, and its consumer flux terminates. Kafka detects pod-0 is gone and triggers a rebalance. The coordinator assigns partition 0 to pod-1. Pod-1 now handles both partitions 0 and 1. Pod-1 encounters the same poison message on partition 0, fails, and its entire consumer flux terminates. Now both partitions are dead — a poison message on one partition cascaded to take down all partitions.

### How Static Assignment Works

We use `.assignment()` instead of `.subscription()`. This tells each consumer "you are responsible for exactly these topic-partitions" — there's no coordinator involvement and no rebalancing protocol.

Each pod extracts its StatefulSet ordinal from its hostname (`${HOSTNAME##*-}`) and uses it as `CDC_PARTITION_INDEX`. Pod `graph-projector-0` assigns itself partition 0 of all four CDC topics, pod `graph-projector-1` assigns itself partition 1, and so on.

### Why StatefulSet and Not Deployment

A Deployment gives pods random names like `graph-projector-7b4f9c-x2k9q` — there's no stable ordinal to derive a partition index from. A StatefulSet gives pods predictable, sequential names: `graph-projector-0`, `graph-projector-1`, etc. These names are stable across restarts — if pod-0 is evicted, the replacement is still named `graph-projector-0` and still maps to partition 0.

---

## Decision 3: Sequential Processing with concatMap

We use `.concatMap(this::processRecord)`, which processes one record at a time, waiting for each to complete (or fail terminally) before starting the next.

---

## Decision 4: Make All Neo4j Write Operations Idempotent

### Why Idempotency Matters

If the pod crashes after processing a record but before the next offset commit (which happens every 5 seconds or 100 records).

An operation is idempotent if applying it twice produces the same result as applying it once.