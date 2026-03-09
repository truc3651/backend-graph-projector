package com.backend.graphprojector.health;

import java.time.Duration;

import org.neo4j.driver.Driver;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.ReactiveHealthIndicator;
import org.springframework.stereotype.Component;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

@Slf4j
@Component
@RequiredArgsConstructor
public class Neo4jHealthIndicator implements ReactiveHealthIndicator {
  private final Driver driver;

  @Override
  public Mono<Health> health() {
    return Mono.fromCallable(
            () -> {
              driver.verifyConnectivity();
              return Health.up().withDetail("status", "connected").build();
            })
        .timeout(Duration.ofSeconds(5))
        .onErrorResume(
            e -> {
              log.error("Neo4j health check failed", e);
              return Mono.just(Health.down().withDetail("error", e.getMessage()).build());
            });
  }
}
