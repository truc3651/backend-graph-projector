package com.backend.graphprojector.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import lombok.Data;

@Configuration
@ConfigurationProperties(prefix = "cdc")
@Data
public class CdcConfig {
  private Topics topics = new Topics();
  private Partition partition = new Partition();
  private Retry retry = new Retry();

  @Data
  public static class Topics {
    private String users;
    private String friendRequests;
    private String follows;
    private String unfollows;
    private String blocks;
    private String unblocks;
  }

  @Data
  public static class Partition {
    private int index;
  }

  @Data
  public static class Retry {
    private int maxAttempts;
    private long initialBackoffSeconds;
    private long maxBackoffSeconds;
    private double jitter;
  }
}
