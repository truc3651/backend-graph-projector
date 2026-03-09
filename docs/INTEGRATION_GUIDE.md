# Backend Graph Projector - Integration Guide

## Overview

This service implements Change Data Capture (CDC) to achieve eventual consistency between PostgreSQL (source of truth) and Neo4j (graph database). It consumes Debezium CDC events from Kafka and projects them to Neo4j.

## Architecture

```
┌──────────────────────┐     ┌─────────────┐     ┌─────────────┐     ┌──────────────────────┐
│ backend-users-mgmt   │────▶│  PostgreSQL │────▶│  Debezium   │────▶│      Kafka           │
│ (writes to PG)       │     │  (source)   │     │  Connect    │     │  (CDC topics)        │
└──────────────────────┘     └─────────────┘     └─────────────┘     └──────────┬───────────┘
                                                                                 │
                                                                                 ▼
┌──────────────────────┐     ┌─────────────┐     ┌───────────────────────────────┐
│ backend-users-mgmt   │◀────│    Neo4j    │◀────│   backend-graph-projector     │
│ (reads from Neo4j)   │     │  (graph)    │     │   (this service)              │
└──────────────────────┘     └─────────────┘     └───────────────────────────────┘
```

## Required Changes to backend-users-management

### 1. Add Database Migration

Copy `migrations/V4__create_social_tables_for_cdc.sql` to:
```
backend-users-management/src/main/resources/db/migration/
```

This creates PostgreSQL tables for:
- `t_follows` - Follow relationships
- `t_blocks` - Block relationships
- `t_friend_list_entries` - Friend list categorization

### 2. Create JPA Entities

Create entities for the new tables:

```java
// FollowEntity.java
@Entity
@Table(name = "t_follows", schema = "users")
public class FollowEntity {
    @Id
    @GeneratedValue(strategy = GenerationType.SEQUENCE, generator = "follows_seq")
    @SequenceGenerator(name = "follows_seq", sequenceName = "users.q_follows_id", allocationSize = 10)
    private Long id;

    @Column(name = "follower_id", nullable = false)
    private Long followerId;

    @Column(name = "followed_id", nullable = false)
    private Long followedId;

    @Column(name = "created_at")
    private Instant createdAt;
}

// BlockEntity.java
@Entity
@Table(name = "t_blocks", schema = "users")
public class BlockEntity {
    @Id
    @GeneratedValue(strategy = GenerationType.SEQUENCE, generator = "blocks_seq")
    @SequenceGenerator(name = "blocks_seq", sequenceName = "users.q_blocks_id", allocationSize = 10)
    private Long id;

    @Column(name = "blocker_id", nullable = false)
    private Long blockerId;

    @Column(name = "blocked_id", nullable = false)
    private Long blockedId;

    @Column(name = "reason")
    private String reason;

    @Column(name = "created_at")
    private Instant createdAt;
}

// FriendListEntryEntity.java
@Entity
@Table(name = "t_friend_list_entries", schema = "users")
public class FriendListEntryEntity {
    @Id
    @GeneratedValue(strategy = GenerationType.SEQUENCE, generator = "friend_list_entries_seq")
    @SequenceGenerator(name = "friend_list_entries_seq", sequenceName = "users.q_friend_list_entries_id", allocationSize = 10)
    private Long id;

    @Column(name = "user_id", nullable = false)
    private Long userId;

    @Column(name = "friend_id", nullable = false)
    private Long friendId;

    @Column(name = "list_name", nullable = false)
    private String listName;

    @Column(name = "created_at")
    private Instant createdAt;
}
```

### 3. Update Services

Modify services to write to PostgreSQL instead of Neo4j:

**SocialConnectionService.java** - Remove Neo4j writes:
```java
// Before (direct Neo4j write):
userNodeRepository.upsertFollow(followerId, followedId);

// After (PostgreSQL write - CDC will sync to Neo4j):
followRepository.save(new FollowEntity(followerId, followedId));
```

**FriendListService.java** - Remove Neo4j writes:
```java
// Before:
userNodeRepository.addToFriendList(userId, friendId, listName);

// After:
friendListEntryRepository.save(new FriendListEntryEntity(userId, friendId, listName));
```

**FriendshipService.java** - Remove Neo4j transaction handling:
```java
// Remove the Neo4j transaction and compensating transaction logic.
// Just write to PostgreSQL - CDC handles Neo4j sync.
```

### 4. Keep Neo4j Read Operations

The `UserNodeRepository` query methods should remain for read operations:
- `findFriends()`
- `findFollowers()`
- `findFollowing()`
- `isBlocked()`
- etc.

### 5. Enable PostgreSQL Logical Replication

For CDC to work, PostgreSQL must have logical replication enabled:

```sql
-- Run as superuser
ALTER SYSTEM SET wal_level = logical;
-- Restart PostgreSQL or reload config
SELECT pg_reload_conf();
```

Verify:
```sql
SHOW wal_level; -- Should return 'logical'
```

## Running the System

### 1. Start Infrastructure

```bash
cd backend-graph-projector
docker-compose up -d
```

This starts:
- Zookeeper
- Kafka
- Kafka UI (http://localhost:8080)
- Debezium Connect
- Neo4j (http://localhost:7474)

### 2. Register Debezium Connector

```bash
chmod +x debezium/register-connector.sh
./debezium/register-connector.sh
```

### 3. Start Graph Projector

```bash
./gradlew bootRun --args='--spring.profiles.active=localdev'
```

### 4. Verify

Check Kafka UI for topics:
- `dbserver.users.t_users`
- `dbserver.users.t_friend_requests`
- `dbserver.users.t_follows`
- `dbserver.users.t_blocks`
- `dbserver.users.t_friend_list_entries`

Check Neo4j Browser for projected data:
```cypher
MATCH (u:User) RETURN u LIMIT 10;
MATCH ()-[r:FRIENDS_WITH]-() RETURN r LIMIT 10;
```

## Configuration

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address |
| `NEO4J_URI` | `bolt://localhost:7687` | Neo4j bolt URI |
| `NEO4J_USERNAME` | `neo4j` | Neo4j username |
| `NEO4J_PASSWORD` | `password` | Neo4j password |
| `NEO4J_DATABASE` | `users` | Neo4j database name |
| `CDC_TOPIC_*` | See application.yml | Topic names for each entity |

## Monitoring

### Health Endpoints

- `GET /actuator/health` - Overall health
- `GET /actuator/health/neo4j` - Neo4j connectivity
- `GET /actuator/health/kafka` - Kafka connectivity

### Metrics

- `GET /actuator/metrics` - All metrics
- `GET /actuator/prometheus` - Prometheus format

## Troubleshooting

### Events Not Being Processed

1. Check Debezium connector status:
   ```bash
   curl http://localhost:8083/connectors/users-postgres-connector/status
   ```

2. Check Kafka topics have messages:
   ```bash
   docker exec kafka kafka-console-consumer \
     --bootstrap-server localhost:9092 \
     --topic dbserver.users.t_users \
     --from-beginning --max-messages 1
   ```

3. Check graph-projector logs for errors

### Neo4j Connection Issues

1. Verify Neo4j is running:
   ```bash
   curl http://localhost:7474
   ```

2. Check credentials in configuration

### Dead Letter Queue

Failed messages are sent to `graph-projector.dlt` topic. Check this topic for processing failures.
