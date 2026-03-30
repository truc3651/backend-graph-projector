package com.backend.graphprojector.neo4j.repository;

import java.util.Map;

import org.springframework.stereotype.Repository;

import com.backend.graphprojector.neo4j.Neo4jSessionFactory;

@Repository
public class UserNodeRepository {
  private final Neo4jSessionFactory sessionFactory;

  public UserNodeRepository(Neo4jSessionFactory sessionFactory) {
    this.sessionFactory = sessionFactory;
  }

  public void upsertUser(String id, String fullName, String profilePictureUrl) {
    String query =
        """
            MERGE (u:User {id: $id})
            SET u.fullName = $fullName,
            u.profilePictureUrl = $profilePictureUrl,
            u.updatedAt = datetime()
        """;
    executeWrite(query, Map.of("id", id, "fullName", fullName, "profilePictureUrl", profilePictureUrl));
  }

  public void deleteUserById(String id) {
    String query = """
            MATCH (u:User {id: $id})
            DETACH DELETE u
        """;
    executeWrite(query, Map.of("id", id));
  }

  public void createFriendship(String userId1, String userId2) {
    String query =
        """
            MERGE (u1:User {id: $userId1})
            MERGE (u2:User {id: $userId2})
            MERGE (u1)-[:FRIENDS_WITH]->(u2)
            MERGE (u2)-[:FRIENDS_WITH]->(u1)
        """;
    executeWrite(query, Map.of("userId1", userId1, "userId2", userId2));
  }

  public void deleteFriendship(String userId1, String userId2) {
    String query =
        """
            MATCH (u1:User {id: $userId1})-[r:FRIENDS_WITH]-(u2:User {id: $userId2})
            DELETE r
        """;
    executeWrite(query, Map.of("userId1", userId1, "userId2", userId2));
  }

  public void createFollow(String followerId, String followedId) {
    String query =
        """
            MERGE (follower:User {id: $followerId})
            MERGE (followed:User {id: $followedId})
            MERGE (follower)-[r:FOLLOWS]->(followed)
            ON CREATE SET r.createdAt = datetime()
        """;
    executeWrite(query, Map.of("followerId", followerId, "followedId", followedId));
  }

  public void deleteFollow(String followerId, String followedId) {
    String query =
        """
            MATCH (follower:User {id: $followerId})-[r:FOLLOWS]->(followed:User {id: $followedId})
            DELETE r
        """;
    executeWrite(query, Map.of("followerId", followerId, "followedId", followedId));
  }

  public void createBlock(String blockerId, String blockedId) {
    String query =
        """
            MERGE (blocker:User {id: $blockerId})
            MERGE (blocked:User {id: $blockedId})
            MERGE (blocker)-[b:BLOCKS]->(blocked)
            ON CREATE SET b.createdAt = datetime()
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
    executeWrite(query, Map.of("blockerId", blockerId, "blockedId", blockedId));
  }

  public void deleteBlock(String blockerId, String blockedId) {
    String query =
        """
            MATCH (blocker:User {id: $blockerId})-[r:BLOCKS]->(blocked:User {id: $blockedId})
            DELETE r
        """;
    executeWrite(query, Map.of("blockerId", blockerId, "blockedId", blockedId));
  }

  private void executeWrite(String query, Map<String, Object> params) {
    try (var session = sessionFactory.openSession()) {
      session.executeWrite(
          tx -> {
            tx.run(query, params).consume();
            return null;
          });
    }
  }
}
