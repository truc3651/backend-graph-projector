package com.backend.graphprojector.cdc.model.payload;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class BlockPayload {
  private Long id;

  @JsonProperty("blocker_id")
  private Long blockerId;

  @JsonProperty("blocked_id")
  private Long blockedId;

  private String reason;

  @JsonProperty("created_at")
  private Long createdAt;
}
