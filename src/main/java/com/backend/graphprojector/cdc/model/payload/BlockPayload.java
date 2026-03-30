package com.backend.graphprojector.cdc.model.payload;

import lombok.Data;
import lombok.NoArgsConstructor;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@Data
public class BlockPayload {
  private String userId;
  private String blockedId;
}
