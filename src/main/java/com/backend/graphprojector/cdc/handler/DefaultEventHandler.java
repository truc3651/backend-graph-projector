package com.backend.graphprojector.cdc.handler;

import reactor.core.publisher.Mono;

public interface DefaultEventHandler<T> {
  Mono<Void> handle(T payload);
}
