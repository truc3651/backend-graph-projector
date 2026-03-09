package com.backend.graphprojector.cdc.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class CdcTransaction {
  private String id;

  @JsonProperty("total_order")
  private Long totalOrder;

  @JsonProperty("data_collection_order")
  private Long dataCollectionOrder;
}
