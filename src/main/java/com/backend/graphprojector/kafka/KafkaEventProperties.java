package com.backend.graphprojector.kafka;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import lombok.Data;

@Data
@Configuration
@ConfigurationProperties(prefix = "kafka-properties")
public class KafkaEventProperties {
  private Topics topics = new Topics();

  @Data
  public static class Topics {
    private String users;
    private String friendRequests;
    private String follows;
    private String unfollows;
    private String blocks;
    private String unblocks;
  }
}
