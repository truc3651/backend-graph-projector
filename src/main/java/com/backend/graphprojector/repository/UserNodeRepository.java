package com.backend.graphprojector.repository;

import java.util.Map;

import org.neo4j.driver.Driver;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.reactivestreams.ReactiveSession;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Repository;

import reactor.core.publisher.Mono;

@Repository
public class UserNodeRepository {
  private final Driver driver;
  private final String database;

  public UserNodeRepository(
      Driver driver, @Value("${spring.neo4j.database:neo4j}") String database) {
    this.driver = driver;
    this.database = database;
  }

  public Mono<Void> upsertUser(Long id, String email) {
    String query =
        """
            MERGE (u:User {id: $id})
            SET u.email = $email,
                u.updatedAt = datetime()
            """;
    return executeWrite(query, Map.of("id", id, "email", email));
  }

  public Mono<Void> deleteUserById(Long id) {
    String query =
        """
            MATCH (u:User {id: $id})
            DETACH DELETE u
            """;
    return executeWrite(query, Map.of("id", id));
  }

  public Mono<Void> createFriendship(Long userId1, Long userId2) {
    String query =
        """
            MERGE (u1:User {id: $userId1})
            MERGE (u2:User {id: $userId2})
            MERGE (u1)-[:FRIENDS_WITH]->(u2)
            MERGE (u2)-[:FRIENDS_WITH]->(u1)
            """;
    return executeWrite(query, Map.of("userId1", userId1, "userId2", userId2));
  }

  public Mono<Void> deleteFriendship(Long userId1, Long userId2) {
    String query =
        """
            MATCH (u1:User {id: $userId1})-[r:FRIENDS_WITH]-(u2:User {id: $userId2})
            DELETE r
            """;
    return executeWrite(query, Map.of("userId1", userId1, "userId2", userId2));
  }

  public Mono<Void> createFollow(Long followerId, Long followedId) {
    String query =
        """
            MERGE (follower:User {id: $followerId})
            MERGE (followed:User {id: $followedId})
            MERGE (follower)-[r:FOLLOWS]->(followed)
            ON CREATE SET r.createdAt = datetime()
            """;
    return executeWrite(query, Map.of("followerId", followerId, "followedId", followedId));
  }

  public Mono<Void> deleteFollow(Long followerId, Long followedId) {
    String query =
        """
            MATCH (follower:User {id: $followerId})-[r:FOLLOWS]->(followed:User {id: $followedId})
            DELETE r
            """;
    return executeWrite(query, Map.of("followerId", followerId, "followedId", followedId));
  }

  public Mono<Void> createBlock(Long blockerId, Long blockedId, String reason) {
    String query =
        """
            MERGE (blocker:User {id: $blockerId})
            MERGE (blocked:User {id: $blockedId})
            MERGE (blocker)-[b:BLOCKS]->(blocked)
            ON CREATE SET b.createdAt = datetime(), b.reason = $reason
            WITH blocker, blocked
            OPTIONAL MATCH (blocker)-[f:FRIENDS_WITH]-(blocked)
            DELETE f
            WITH blocker, blocked
            OPTIONAL MATCH (blocker)-[fo1:FOLLOWS]->(blocked)
            DELETE fo1
            WITH blocker, blocked
            OPTIONAL MATCH (blocked)-[fo2:FOLLOWS]->(blocker)
            DELETE fo2
            """;
    return executeWrite(
        query,
        Map.of(
            "blockerId",
            blockerId,
            "blockedId",
            blockedId,
            "reason",
            reason != null ? reason : ""));
  }

  public Mono<Void> deleteBlock(Long blockerId, Long blockedId) {
    String query =
        """
            MATCH (blocker:User {id: $blockerId})-[r:BLOCKS]->(blocked:User {id: $blockedId})
            DELETE r
            """;
    return executeWrite(query, Map.of("blockerId", blockerId, "blockedId", blockedId));
  }

  private Mono<Void> executeWrite(String query, Map<String, Object> params) {
    SessionConfig config = SessionConfig.builder().withDatabase(database).build();
    return Mono.usingWhen(
        Mono.fromSupplier(() -> driver.session(ReactiveSession.class, config)),
        session ->
            Mono.from(
                    session.executeWrite(
                        tx ->
                            Mono.from(tx.run(query, params)).flatMap(r -> Mono.from(r.consume()))))
                .then(),
        session -> Mono.from(session.close()));
  }
}
