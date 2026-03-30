package com.backend.graphprojector.neo4j;

import java.util.concurrent.TimeUnit;

import org.neo4j.driver.Config;
import org.neo4j.driver.Driver;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.backend.graphprojector.neo4j.settings.Neo4jConnectionSettings;
import com.backend.graphprojector.neo4j.settings.Neo4jConnectionSettingsProvider;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Configuration
public class Neo4jDriverConfig {
  // Fetch ONCE and expose as a bean — no more double calls in driverFactory and neo4jDatabase
  @Bean
  public Neo4jConnectionSettings neo4jConnectionSettings(
      Neo4jConnectionSettingsProvider settingsProvider) {
    return settingsProvider.provide();
  }

  @Bean
  protected Config neo4jCommonConfig() {
    return Config.builder()
        .withMaxConnectionPoolSize(50)
        // If pool is exhausted, request waits up to 60 seconds
        .withConnectionAcquisitionTimeout(60, TimeUnit.SECONDS)
        // How long to wait when opening a NEW connection to Neo4j
        .withConnectionTimeout(30, TimeUnit.SECONDS)
        // Maximum lifetime of a connection before it's CLOSED and recreated
        .withMaxConnectionLifetime(1, TimeUnit.HOURS)
        // Timeout for checking if an IDLE connection is still alive before using it
        .withConnectionLivenessCheckTimeout(5, TimeUnit.SECONDS)
        .build();
  }

  @Bean
  protected Driver neo4jDriver(Neo4jDriverFactory driverFactory) {
    return driverFactory.getDriver(neo4jCommonConfig());
  }

  @Bean("neo4jDatabase")
  public String neo4jDatabase(Neo4jConnectionSettingsProvider settingsProvider) {
    return settingsProvider.provide().getDatabase();
  }
}
