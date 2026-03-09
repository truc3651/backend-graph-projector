package com.backend.graphprojector.cdc.handler;

import com.backend.graphprojector.cdc.model.CdcEnvelope;

import reactor.core.publisher.Mono;

public interface CdcEventHandler<T> {
  Mono<Void> handle(CdcEnvelope<T> envelope);

  Class<T> getPayloadClass();
}
