package com.backend.graphprojector.cdc.handler;

import com.backend.graphprojector.cdc.model.CdcEnvelope;

public interface CdcEventHandler<T> {
  void handle(CdcEnvelope<T> envelope);
}
