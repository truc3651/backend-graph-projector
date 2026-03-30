package com.backend.graphprojector.neo4j;

import org.neo4j.driver.Config;
import org.neo4j.driver.Driver;
import org.springframework.stereotype.Component;

import com.backend.graphprojector.neo4j.settings.Neo4jConnectionSettings;

import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Component
@Slf4j
@AllArgsConstructor
public class Neo4jDriverFactory {
  private final Neo4jConnectionSettings settings;

  public Driver getDriver(Config commonConfig) {
    Neo4jPropertiesHolder properties =
        Neo4jPropertiesHolder.builder()
            .config(commonConfig)
            .host(settings.getHost())
            .port(settings.getPort())
            .username(settings.getUsername())
            .password(settings.getPassword())
            .build();

    log.info("Neo4j URI: {}", properties.getUri());
    log.info("Neo4j Username: {}", properties.getUsername());

    return properties.toDriver();
  }
}
