package com.backend.graphprojector.cdc.handler;

import java.util.Objects;

import org.springframework.stereotype.Component;

import com.backend.graphprojector.cdc.model.CdcEnvelope;
import com.backend.graphprojector.cdc.model.payload.FollowPayload;
import com.backend.graphprojector.repository.UserNodeRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

@Slf4j
@Component
@RequiredArgsConstructor
public class FollowEventHandler implements CdcEventHandler<FollowPayload> {
  private final UserNodeRepository userNodeRepository;

  @Override
  public Mono<Void> handle(CdcEnvelope<FollowPayload> envelope) {
    if (envelope.isCreate()) {
      return handleCreate(envelope.getAfter());
    }
    if (envelope.isDelete()) {
      return handleDelete(envelope.getBefore());
    }
    return Mono.empty();
  }

  private Mono<Void> handleCreate(FollowPayload payload) {
    if (!isValid(payload)) {
      return Mono.empty();
    }
    return userNodeRepository
        .createFollow(payload.getFollowerId(), payload.getFollowedId())
        .doOnSuccess(
            v ->
                log.info(
                    "Created follow: {} -> {}", payload.getFollowerId(), payload.getFollowedId()));
  }

  private Mono<Void> handleDelete(FollowPayload payload) {
    if (!isValid(payload)) {
      return Mono.empty();
    }
    return userNodeRepository
        .deleteFollow(payload.getFollowerId(), payload.getFollowedId())
        .doOnSuccess(
            v ->
                log.info(
                    "Deleted follow: {} -> {}", payload.getFollowerId(), payload.getFollowedId()));
  }

  private boolean isValid(FollowPayload payload) {
    return Objects.nonNull(payload)
        && Objects.nonNull(payload.getFollowerId())
        && Objects.nonNull(payload.getFollowedId());
  }

  @Override
  public Class<FollowPayload> getPayloadClass() {
    return FollowPayload.class;
  }
}
