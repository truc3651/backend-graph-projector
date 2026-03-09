package com.backend.graphprojector.health;

import java.time.Duration;
import java.util.Set;

import org.apache.kafka.clients.admin.AdminClient;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.ReactiveHealthIndicator;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaHealthIndicator implements ReactiveHealthIndicator {
  private final KafkaAdmin kafkaAdmin;

  @Override
  public Mono<Health> health() {
    return Mono.fromCallable(
            () -> {
              try (AdminClient adminClient =
                  AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
                Set<String> topicNames = adminClient.listTopics().names().get();
                return Health.up()
                    .withDetail("status", "connected")
                    .withDetail("availableTopics", topicNames.size())
                    .build();
              }
            })
        .timeout(Duration.ofSeconds(5))
        .onErrorResume(
            e -> {
              log.error("Kafka health check failed", e);
              return Mono.just(Health.down().withDetail("error", e.getMessage()).build());
            });
  }
}
