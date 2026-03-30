package com.backend.graphprojector.cdc.model.payload;

import java.time.OffsetDateTime;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class FriendRequestPayload {
  private String id;

  @JsonProperty("requester_id")
  private String requesterId;

  @JsonProperty("addressee_id")
  private String addresseeId;

  private String status;

  @JsonProperty("created_at")
  private OffsetDateTime createdAt;

  @JsonProperty("updated_at")
  private OffsetDateTime updatedAt;

  public boolean isAccepted() {
    return "ACCEPTED".equals(status);
  }

  public boolean isRemoved() {
    return "DECLINED".equals(status) || "CANCELLED".equals(status);
  }
}
