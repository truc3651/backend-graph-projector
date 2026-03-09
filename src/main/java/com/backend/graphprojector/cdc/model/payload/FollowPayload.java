package com.backend.graphprojector.cdc.model.payload;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class FollowPayload {
  private Long id;

  @JsonProperty("follower_id")
  private Long followerId;

  @JsonProperty("followed_id")
  private Long followedId;

  @JsonProperty("created_at")
  private Long createdAt;
}
