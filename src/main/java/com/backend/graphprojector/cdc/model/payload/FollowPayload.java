package com.backend.graphprojector.cdc.model.payload;

import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
public class FollowPayload {
  private String userId;
  private String followedId;
}
