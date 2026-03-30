package com.backend.graphprojector.cdc.model.payload;

import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
public class UnblockPayload {
  private String userId;
  private String blockedId;
}
