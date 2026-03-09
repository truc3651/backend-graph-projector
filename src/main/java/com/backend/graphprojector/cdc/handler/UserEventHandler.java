package com.backend.graphprojector.cdc.handler;

import java.util.Objects;

import org.springframework.stereotype.Component;

import com.backend.graphprojector.cdc.model.CdcEnvelope;
import com.backend.graphprojector.cdc.model.payload.UserPayload;
import com.backend.graphprojector.repository.UserNodeRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

@Slf4j
@Component
@RequiredArgsConstructor
public class UserEventHandler implements CdcEventHandler<UserPayload> {
  private final UserNodeRepository userNodeRepository;

  @Override
  public Mono<Void> handle(CdcEnvelope<UserPayload> envelope) {
    if (envelope.isCreate() || envelope.isUpdate()) {
      return handleCreateOrUpdate(envelope.getAfter());
    }
    if (envelope.isDelete()) {
      return handleDelete(envelope.getBefore());
    }
    return Mono.empty();
  }

  private Mono<Void> handleCreateOrUpdate(UserPayload payload) {
    if (!isValid(payload)) {
      return Mono.empty();
    }
    return userNodeRepository
        .upsertUser(payload.getId(), payload.getEmail())
        .doOnSuccess(v -> log.info("Upserted user node: id={}", payload.getId()));
  }

  private Mono<Void> handleDelete(UserPayload payload) {
    if (!isValid(payload)) {
      return Mono.empty();
    }
    return userNodeRepository
        .deleteUserById(payload.getId())
        .doOnSuccess(v -> log.info("Deleted user node: id={}", payload.getId()));
  }

  private boolean isValid(UserPayload payload) {
    return Objects.nonNull(payload) && Objects.nonNull(payload.getId());
  }

  @Override
  public Class<UserPayload> getPayloadClass() {
    return UserPayload.class;
  }
}
