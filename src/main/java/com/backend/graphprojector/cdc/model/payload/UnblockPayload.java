package com.backend.graphprojector.cdc.model.payload;

import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
public class UnblockPayload {
  private Long userId;
  private Long blockedId;
}
