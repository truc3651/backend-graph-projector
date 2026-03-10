package com.backend.graphprojector.cdc.handler;

import java.util.Objects;

import org.springframework.stereotype.Component;

import com.backend.graphprojector.cdc.model.payload.FollowPayload;
import com.backend.graphprojector.repository.UserNodeRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

@Slf4j
@Component
@RequiredArgsConstructor
public class FollowEventHandler implements DefaultEventHandler<FollowPayload> {
  private final UserNodeRepository userNodeRepository;

  @Override
  public Mono<Void> handle(FollowPayload payload) {
    if (!isValid(payload)) {
      return Mono.empty();
    }
    return userNodeRepository
        .createFollow(payload.getUserId(), payload.getFollowedId())
        .doOnSuccess(
            v ->
                log.info("Created follow: {} -> {}", payload.getUserId(), payload.getFollowedId()));
  }

  private boolean isValid(FollowPayload payload) {
    return Objects.nonNull(payload)
        && Objects.nonNull(payload.getUserId())
        && Objects.nonNull(payload.getFollowedId());
  }
}
