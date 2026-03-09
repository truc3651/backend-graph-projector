package com.backend.graphprojector.entity;

import java.time.Instant;

import org.springframework.data.neo4j.core.schema.Id;
import org.springframework.data.neo4j.core.schema.Node;

import lombok.Data;
import lombok.NoArgsConstructor;

@Node("User")
@Data
@NoArgsConstructor
public class UserNode {
  @Id private Long id;
  private String email;
  private Instant updatedAt;

  public UserNode(Long id, String email) {
    this.id = id;
    this.email = email;
    this.updatedAt = Instant.now();
  }
}
