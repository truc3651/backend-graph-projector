package com.backend.graphprojector.neo4j;

import java.text.MessageFormat;
import java.util.Optional;

import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Config;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Neo4jPropertiesHolder {
  private static final String NEO4J_URI_TEMPLATE = "bolt://{0}:{1}";

  private Config config;
  private String host;
  private String port;
  private String username;
  private String password;

  public Driver toDriver() {
    Config driverConfig = Optional.ofNullable(config).orElseGet(Config::defaultConfig);
    return GraphDatabase.driver(getUri(), AuthTokens.basic(username, password), driverConfig);
  }

  public String getUri() {
    return MessageFormat.format(NEO4J_URI_TEMPLATE, host, port);
  }
}
