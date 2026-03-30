package com.backend.graphprojector.neo4j;

import org.neo4j.driver.Driver;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

import lombok.RequiredArgsConstructor;

@Component("neo4jHealthIndicator")
@RequiredArgsConstructor
public class Neo4jHealthIndicator implements HealthIndicator {
  private final Driver neo4jDriver;

  @Override
  public Health health() {
    try {
      neo4jDriver.verifyConnectivity();
      return Health.up().build();
    } catch (Exception ex) {
      return Health.down().withException(ex).build();
    }
  }
}
