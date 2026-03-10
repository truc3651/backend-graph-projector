package com.backend.graphprojector.cdc.handler;

import java.util.Objects;

import org.springframework.stereotype.Component;

import com.backend.graphprojector.cdc.model.payload.UnfollowPayload;
import com.backend.graphprojector.repository.UserNodeRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

@Slf4j
@Component
@RequiredArgsConstructor
public class UnfollowEventHandler implements DefaultEventHandler<UnfollowPayload> {
  private final UserNodeRepository userNodeRepository;

  @Override
  public Mono<Void> handle(UnfollowPayload payload) {
    if (!isValid(payload)) {
      return Mono.empty();
    }
    return userNodeRepository
        .deleteFollow(payload.getUserId(), payload.getFollowedId())
        .doOnSuccess(
            v ->
                log.info("Deleted follow: {} -> {}", payload.getUserId(), payload.getFollowedId()));
  }

  private boolean isValid(UnfollowPayload payload) {
    return Objects.nonNull(payload)
        && Objects.nonNull(payload.getUserId())
        && Objects.nonNull(payload.getFollowedId());
  }
}
