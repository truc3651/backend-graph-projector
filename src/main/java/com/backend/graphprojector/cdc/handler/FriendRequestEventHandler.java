package com.backend.graphprojector.cdc.handler;

import java.util.Objects;

import org.springframework.stereotype.Component;

import com.backend.graphprojector.cdc.model.CdcEnvelope;
import com.backend.graphprojector.cdc.model.payload.FriendRequestPayload;
import com.backend.graphprojector.neo4j.repository.UserNodeRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@RequiredArgsConstructor
public class FriendRequestEventHandler implements CdcEventHandler<FriendRequestPayload> {
  private final UserNodeRepository userNodeRepository;

  @Override
  public void handle(CdcEnvelope<FriendRequestPayload> envelope) {
    if (envelope.isCreate()) {
      handleCreate(envelope.getAfter());
    } else if (envelope.isUpdate()) {
      handleUpdate(envelope.getBefore(), envelope.getAfter());
    } else if (envelope.isDelete()) {
      handleDelete(envelope.getBefore());
    }
  }

  private void handleCreate(FriendRequestPayload payload) {
    if (Objects.isNull(payload)) {
      return;
    }
    if (payload.isAccepted()) {
      createFriendship(payload);
    }
  }

  private void handleUpdate(FriendRequestPayload before, FriendRequestPayload after) {
    if (Objects.isNull(after)) {
      return;
    }
    boolean wasAccepted = Objects.nonNull(before) && before.isAccepted();
    boolean isNowAccepted = after.isAccepted();
    boolean isNowRemoved = after.isRemoved();

    if (!wasAccepted && isNowAccepted) {
      createFriendship(after);
    } else if (wasAccepted && isNowRemoved) {
      deleteFriendship(after);
    }
  }

  private void handleDelete(FriendRequestPayload before) {
    if (Objects.isNull(before)) {
      return;
    }
    if (before.isAccepted()) {
      deleteFriendship(before);
    }
  }

  private void createFriendship(FriendRequestPayload payload) {
    if (!isValid(payload)) {
      return;
    }
    userNodeRepository.createFriendship(payload.getRequesterId(), payload.getAddresseeId());
    log.info("Created friendship: {} <-> {}", payload.getRequesterId(), payload.getAddresseeId());
  }

  private void deleteFriendship(FriendRequestPayload payload) {
    if (!isValid(payload)) {
      return;
    }
    userNodeRepository.deleteFriendship(payload.getRequesterId(), payload.getAddresseeId());
    log.info("Deleted friendship: {} <-> {}", payload.getRequesterId(), payload.getAddresseeId());
  }

  private boolean isValid(FriendRequestPayload payload) {
    return Objects.nonNull(payload.getRequesterId()) && Objects.nonNull(payload.getAddresseeId());
  }
}
