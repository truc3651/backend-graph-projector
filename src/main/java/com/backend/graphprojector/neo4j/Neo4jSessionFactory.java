package com.backend.graphprojector.neo4j;

import org.neo4j.driver.Driver;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

@Component
public class Neo4jSessionFactory {
  private final Driver neo4jDriver;
  private final String neo4jDatabase;

  public Neo4jSessionFactory(Driver neo4jDriver, @Qualifier("neo4jDatabase") String neo4jDatabase) {
    this.neo4jDriver = neo4jDriver;
    this.neo4jDatabase = neo4jDatabase;
  }

  private SessionConfig sessionConfig() {
    return SessionConfig.builder().withDatabase(neo4jDatabase).build();
  }

  public Session openSession() {
    return neo4jDriver.session(sessionConfig());
  }
}
