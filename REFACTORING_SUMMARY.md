# Neo4j Write Operations Refactoring Summary

## Overview
Successfully moved all Neo4j write operations from `backend-users-management` to `backend-graph-projector`. The architecture now follows a clear separation:
- **backend-users-management**: Handles PostgreSQL reads/writes and Neo4j reads only
- **backend-graph-projector**: Consumes CDC events from Kafka and performs all Neo4j writes

## Changes in backend-graph-projector

### 1. New Event Handler Created
**File**: `src/main/java/com/backend/graphprojector/cdc/handler/FriendListEntryEventHandler.java`
- Handles CDC events for friend list entries
- CREATE operation: Calls `userNodeRepository.addToFriendList()`
- DELETE operation: Calls `userNodeRepository.removeFromFriendList()`

### 2. Updated CdcConsumer
**File**: `src/main/java/com/backend/graphprojector/kafka/CdcConsumer.java`

**Added 3 new Kafka listeners:**
- `consumeFollowEvents()` - Listens to `${cdc.topics.follows}` topic
- `consumeBlockEvents()` - Listens to `${cdc.topics.blocks}` topic
- `consumeFriendListEntryEvents()` - Listens to `${cdc.topics.friend-list-entries}` topic

**Fixed topic name:**
- Changed `${cdc.topics.friend-ships}` to `${cdc.topics.friend-requests}` (line 40)

**Complete Kafka Listener Coverage:**
1. `consumeUserEvents` → users topic → UserEventHandler
2. `consumeFriendRequestEvents` → friend-requests topic → FriendRequestEventHandler
3. `consumeFollowEvents` → follows topic → FollowEventHandler
4. `consumeBlockEvents` → blocks topic → BlockEventHandler
5. `consumeFriendListEntryEvents` → friend-list-entries topic → FriendListEntryEventHandler

### 3. Neo4j Repository Methods Already Present
**File**: `src/main/java/com/backend/graphprojector/repository/UserNodeRepository.java`

All necessary write operations were already implemented:
- `upsertUser()` - Create/update user nodes
- `deleteUserById()` - Delete user nodes
- `createFriendship()` - Create bidirectional FRIENDS_WITH relationships
- `deleteFriendship()` - Remove FRIENDS_WITH relationships
- `createFollow()` - Create FOLLOWS relationships
- `deleteFollow()` - Remove FOLLOWS relationships
- `createBlock()` - Create BLOCKS relationships with cascading deletes of conflicting relationships
- `deleteBlock()` - Remove BLOCKS relationships
- `addToFriendList()` - Create IN_LIST relationships
- `removeFromFriendList()` - Remove IN_LIST relationships

## Changes in backend-users-management

### 1. UserService
**File**: `src/main/java/com/backend/users/services/UserService.java`

**Removed:**
- `ensureUserNodeExists(Long id)` method
- `ensureUserNodeExists(UserEntity user)` method
- `UserNodeRepository` dependency
- Imports: `UserNode`, `UserNodeRepository`

**Kept:**
- `UserRepository` dependency for PostgreSQL operations
- `findUserById()` method

### 2. SocialConnectionService
**File**: `src/main/java/com/backend/users/services/SocialConnectionService.java`

**Removed:**
- `follow()` method - Neo4j write operation
- `unfollow()` method - Neo4j write operation
- `block()` method - Neo4j write operation
- `unblock()` method - Neo4j write operation
- `UserService` dependency

**Kept:**
- `UserNodeRepository` dependency (for read operations only)
- `getFollowing()` - Neo4j read
- `getFollowers()` - Neo4j read
- `getBlockedUsers()` - Neo4j read

### 3. FriendshipService
**File**: `src/main/java/com/backend/users/services/FriendshipService.java`

**Removed:**
- `unfriend()` method - Neo4j write operation
- `validateUnfriend()` private method
- Commented-out `createFriendshipNodes()` method (lines 224-231)
- Neo4j write logic from `acceptFriendRequest()` including error compensation logic
- `UserService` dependency
- `TransactionalOperator` dependency

**Updated:**
- `acceptFriendRequest()` - Now only updates PostgreSQL (sets status to ACCEPTED)
  - Removed call to `createFriendshipNodes()`
  - Removed Neo4j error handling and compensation logic

**Kept:**
- `UserNodeRepository` dependency (for read operations only)
- `sendFriendRequest()` - PostgreSQL operation
- `rejectFriendRequest()` - PostgreSQL operation
- `cancelFriendRequest()` - PostgreSQL operation
- `getPendingFriendRequests()` - PostgreSQL read
- `getSentFriendRequests()` - PostgreSQL read
- `getFriends()` - Neo4j read
- `getFriendSuggestions()` - Neo4j read

### 4. FriendshipController
**File**: `src/main/java/com/backend/users/controllers/FriendshipController.java`

**Removed:**
- `DELETE /{friendId}` endpoint - `unfriend()` method

**Kept:**
- All other endpoints remain functional

### 5. SocialConnectionController
**File**: `src/main/java/com/backend/users/controllers/SocialConnectionController.java`

**Removed:**
- `POST /follow/{followerId}` endpoint - `follow()` method
- `DELETE /follow/{followerId}` endpoint - `unfollow()` method
- `POST /block` endpoint - `block()` method
- `DELETE /block/{userId}` endpoint - `unblock()` method
- Unused imports: `ResponseEntity`, `BlockRequestDto`, `@Valid`

**Kept:**
- `GET /following` - Read followi users
- `GET /followers` - Read follower users
- `GET /blocked` - Read blocked users

## Architecture Flow

### Before Refactoring
```
User Request → Controller → Service → UserNodeRepository (Neo4j write)
                                   ↓
                                PostgreSQL write
```
**Problem**: @Transactional doesn't work across databases

### After Refactoring
```
User Request → Controller → Service → PostgreSQL write
                                          ↓
                                    Debezium CDC
                                          ↓
                                    Kafka Topic
                                          ↓
                    backend-graph-projector (CdcConsumer)
                                          ↓
                              Event Handler → Neo4j write
```

## Data Flow by Operation

### User Operations
1. User created/updated/deleted in PostgreSQL
2. CDC event published to `users` topic
3. `UserEventHandler` processes event
4. Neo4j user node created/updated/deleted via `upsertUser()` or `deleteUserById()`

### Friend Request Operations
1. Friend request status changed to ACCEPTED in PostgreSQL
2. CDC event published to `friend-requests` topic
3. `FriendRequestEventHandler` processes event
4. Neo4j FRIENDS_WITH relationships created via `createFriendship()`
5. If friend request deleted while ACCEPTED, relationships deleted via `deleteFriendship()`

### Follow Operations
1. Follow record created/deleted in PostgreSQL (via separate service/table)
2. CDC event published to `follows` topic
3. `FollowEventHandler` processes event
4. Neo4j FOLLOWS relationship created/deleted via `createFollow()`/`deleteFollow()`

### Block Operations
1. Block record created/deleted in PostgreSQL
2. CDC event published to `blocks` topic
3. `BlockEventHandler` processes event
4. Neo4j BLOCKS relationship created via `createBlock()` (with cascading deletes)
5. Or deleted via `deleteBlock()`

### Friend List Entry Operations
1. Friend list entry created/deleted in PostgreSQL
2. CDC event published to `friend-list-entries` topic
3. `FriendListEntryEventHandler` processes event
4. Neo4j IN_LIST relationship created/deleted via `addToFriendList()`/`removeFromFriendList()`

## Benefits of This Architecture

1. **Transaction Integrity**: Each database has its own transaction boundary
2. **Eventual Consistency**: Neo4j graph is eventually consistent with PostgreSQL
3. **Fault Tolerance**: Kafka provides retry and DLQ for failed Neo4j writes
4. **Separation of Concerns**: backend-users-management handles business logic, backend-graph-projector handles graph projection
5. **Scalability**: Graph projector can be scaled independently
6. **Idempotency**: Neo4j operations use MERGE for idempotent writes

## Testing Considerations

- Verify CDC events are properly published from PostgreSQL
- Ensure Kafka topics are configured correctly
- Test event handlers process all CDC operations (CREATE, UPDATE, DELETE)
- Validate Neo4j graph consistency after PostgreSQL operations
- Test DLQ behavior for failed Neo4j writes
- Verify idempotency of graph operations

## Configuration Requirements

### backend-graph-projector
Ensure `application.yml` has correct topic mappings:
```yaml
cdc:
  topics:
    users: users
    friend-requests: friend-requests
    follows: follows
    blocks: blocks
    friend-list-entries: friend-list-entries
  dead-letter-topic: dlq
```

### Debezium CDC Connector
Ensure topics are configured in Debezium for:
- PostgreSQL users table → `users` topic
- PostgreSQL friend_requests table → `friend-requests` topic
- PostgreSQL follows table → `follows` topic
- PostgreSQL blocks table → `blocks` topic
- PostgreSQL friend_list_entries table → `friend-list-entries` topic

## Migration Notes

After deploying this refactoring:
1. Existing client applications should stop calling removed endpoints
2. Follow/unfollow operations should be handled through dedicated PostgreSQL tables
3. Block/unblock operations should be handled through dedicated PostgreSQL tables
4. Friend list operations should be handled through dedicated PostgreSQL tables
5. Monitor Kafka lag to ensure graph projector keeps up with CDC events
