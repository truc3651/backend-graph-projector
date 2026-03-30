package com.backend.graphprojector.cdc.handler;

import com.backend.graphprojector.cdc.model.BaseEvent;
import com.fasterxml.jackson.core.type.TypeReference;

public interface DefaultEventHandler<T> {
  TypeReference<BaseEvent<T>> getEventType();
  void handle(T payload);
}
