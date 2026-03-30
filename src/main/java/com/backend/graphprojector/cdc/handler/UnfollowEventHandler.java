package com.backend.graphprojector.cdc.handler;

import java.util.Objects;

import org.springframework.stereotype.Component;

import com.backend.graphprojector.cdc.model.BaseEvent;
import com.backend.graphprojector.cdc.model.payload.UnblockPayload;
import com.backend.graphprojector.cdc.model.payload.UnfollowPayload;
import com.backend.graphprojector.neo4j.repository.UserNodeRepository;
import com.fasterxml.jackson.core.type.TypeReference;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@RequiredArgsConstructor
public class UnfollowEventHandler implements DefaultEventHandler<UnfollowPayload> {
  private final UserNodeRepository userNodeRepository;

  @Override
  public TypeReference<BaseEvent<UnfollowPayload>> getEventType() {
    return new TypeReference<BaseEvent<UnfollowPayload>>() {};
  }

  @Override
  public void handle(UnfollowPayload payload) {
    if (!isValid(payload)) {
      return;
    }
    userNodeRepository.deleteFollow(payload.getUserId(), payload.getFollowedId());
    log.info("Deleted follow: {} -> {}", payload.getUserId(), payload.getFollowedId());
  }

  private boolean isValid(UnfollowPayload payload) {
    return Objects.nonNull(payload)
        && Objects.nonNull(payload.getUserId())
        && Objects.nonNull(payload.getFollowedId());
  }
}
