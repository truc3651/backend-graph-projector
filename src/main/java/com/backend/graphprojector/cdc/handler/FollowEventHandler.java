package com.backend.graphprojector.cdc.handler;

import java.util.Objects;

import org.springframework.stereotype.Component;

import com.backend.graphprojector.cdc.model.BaseEvent;
import com.backend.graphprojector.cdc.model.payload.BlockPayload;
import com.backend.graphprojector.cdc.model.payload.FollowPayload;
import com.backend.graphprojector.neo4j.repository.UserNodeRepository;
import com.fasterxml.jackson.core.type.TypeReference;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@RequiredArgsConstructor
public class FollowEventHandler implements DefaultEventHandler<FollowPayload> {
  private final UserNodeRepository userNodeRepository;

  @Override
  public TypeReference<BaseEvent<FollowPayload>> getEventType() {
    return new TypeReference<BaseEvent<FollowPayload>>() {};
  }

  @Override
  public void handle(FollowPayload payload) {
    if (!isValid(payload)) {
      return;
    }
    userNodeRepository.createFollow(payload.getUserId(), payload.getFollowedId());
    log.info("Created follow: {} -> {}", payload.getUserId(), payload.getFollowedId());
  }

  private boolean isValid(FollowPayload payload) {
    return Objects.nonNull(payload)
        && Objects.nonNull(payload.getUserId())
        && Objects.nonNull(payload.getFollowedId());
  }
}
