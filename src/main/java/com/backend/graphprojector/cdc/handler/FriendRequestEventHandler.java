package com.backend.graphprojector.cdc.handler;

import java.util.Objects;

import org.springframework.stereotype.Component;

import com.backend.graphprojector.cdc.model.CdcEnvelope;
import com.backend.graphprojector.cdc.model.payload.FriendRequestPayload;
import com.backend.graphprojector.repository.UserNodeRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

@Slf4j
@Component
@RequiredArgsConstructor
public class FriendRequestEventHandler implements CdcEventHandler<FriendRequestPayload> {
  private final UserNodeRepository userNodeRepository;

  @Override
  public Mono<Void> handle(CdcEnvelope<FriendRequestPayload> envelope) {
    if (envelope.isCreate()) {
      return handleCreate(envelope.getAfter());
    }
    if (envelope.isUpdate()) {
      return handleUpdate(envelope.getBefore(), envelope.getAfter());
    }
    if (envelope.isDelete()) {
      return handleDelete(envelope.getBefore());
    }
    return Mono.empty();
  }

  private Mono<Void> handleCreate(FriendRequestPayload payload) {
    if (Objects.isNull(payload)) {
      return Mono.empty();
    }
    if (payload.isAccepted()) {
      return createFriendship(payload);
    }
    return Mono.empty();
  }

  private Mono<Void> handleUpdate(FriendRequestPayload before, FriendRequestPayload after) {
    if (Objects.isNull(after)) {
      return Mono.empty();
    }
    boolean wasAccepted = Objects.nonNull(before) && before.isAccepted();
    boolean isNowAccepted = after.isAccepted();
    boolean isNowRemoved = after.isRemoved();

    if (!wasAccepted && isNowAccepted) {
      return createFriendship(after);
    }
    if (wasAccepted && isNowRemoved) {
      return deleteFriendship(after);
    }
    return Mono.empty();
  }

  private Mono<Void> handleDelete(FriendRequestPayload before) {
    if (Objects.isNull(before)) {
      return Mono.empty();
    }
    if (before.isAccepted()) {
      return deleteFriendship(before);
    }
    return Mono.empty();
  }

  private Mono<Void> createFriendship(FriendRequestPayload payload) {
    if (!isValid(payload)) {
      return Mono.empty();
    }
    return userNodeRepository
        .createFriendship(payload.getRequesterId(), payload.getAddresseeId())
        .doOnSuccess(
            v ->
                log.info(
                    "Created friendship: {} <-> {}",
                    payload.getRequesterId(),
                    payload.getAddresseeId()));
  }

  private Mono<Void> deleteFriendship(FriendRequestPayload payload) {
    if (!isValid(payload)) {
      return Mono.empty();
    }
    return userNodeRepository
        .deleteFriendship(payload.getRequesterId(), payload.getAddresseeId())
        .doOnSuccess(
            v ->
                log.info(
                    "Deleted friendship: {} <-> {}",
                    payload.getRequesterId(),
                    payload.getAddresseeId()));
  }

  private boolean isValid(FriendRequestPayload payload) {
    return Objects.nonNull(payload.getRequesterId()) && Objects.nonNull(payload.getAddresseeId());
  }

  @Override
  public Class<FriendRequestPayload> getPayloadClass() {
    return FriendRequestPayload.class;
  }
}
