package com.backend.graphprojector.cdc.handler;

import java.util.Objects;

import org.springframework.stereotype.Component;

import com.backend.graphprojector.cdc.model.BaseEvent;
import com.backend.graphprojector.cdc.model.payload.BlockPayload;
import com.backend.graphprojector.neo4j.repository.UserNodeRepository;
import com.fasterxml.jackson.core.type.TypeReference;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@RequiredArgsConstructor
public class BlockEventHandler implements DefaultEventHandler<BlockPayload> {
  private final UserNodeRepository userNodeRepository;

  @Override
  public TypeReference<BaseEvent<BlockPayload>> getEventType() {
    return new TypeReference<BaseEvent<BlockPayload>>() {};
  }

  @Override
  public void handle(BlockPayload payload) {
    if (!isValid(payload)) {
      return;
    }
    System.out.println(">>payload " + payload);
    userNodeRepository.createBlock(payload.getUserId(), payload.getBlockedId());
    log.info("Created block: {} -> {}", payload.getUserId(), payload.getBlockedId());
  }

  private boolean isValid(BlockPayload payload) {
    return Objects.nonNull(payload)
        && Objects.nonNull(payload.getUserId())
        && Objects.nonNull(payload.getBlockedId());
  }
}
