package com.backend.graphprojector.kafka;

import java.util.Map;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

@Component("kafkaHealthIndicator")
public class KafkaHealthIndicator implements HealthIndicator {
  private final String bootstrapServers;

  public KafkaHealthIndicator(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
    this.bootstrapServers = bootstrapServers;
  }

  @Override
  public Health health() {
    try (AdminClient admin =
        AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
      admin.listTopics().names().get();
      return Health.up().build();
    } catch (Exception ex) {
      return Health.down().withException(ex).build();
    }
  }
}
