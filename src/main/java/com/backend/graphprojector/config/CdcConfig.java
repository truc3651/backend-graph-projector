package com.backend.graphprojector.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import lombok.Data;

@Configuration
@ConfigurationProperties(prefix = "cdc")
@Data
public class CdcConfig {
  private Topics topics = new Topics();
  private String deadLetterTopic;

  @Data
  public static class Topics {
    private String users;
    private String friendRequests;
    private String follows;
    private String blocks;
  }
}
