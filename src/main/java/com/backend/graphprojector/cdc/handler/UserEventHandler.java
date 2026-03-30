package com.backend.graphprojector.cdc.handler;

import java.util.Objects;

import org.springframework.stereotype.Component;

import com.backend.graphprojector.cdc.model.CdcEnvelope;
import com.backend.graphprojector.cdc.model.payload.UserPayload;
import com.backend.graphprojector.neo4j.repository.UserNodeRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@RequiredArgsConstructor
public class UserEventHandler implements CdcEventHandler<UserPayload> {
  private final UserNodeRepository userNodeRepository;

  @Override
  public void handle(CdcEnvelope<UserPayload> envelope) {
    if (envelope.isCreate() || envelope.isUpdate()) {
      handleCreateOrUpdate(envelope.getAfter());
    } else if (envelope.isDelete()) {
      handleDelete(envelope.getBefore());
    }
  }

  private void handleCreateOrUpdate(UserPayload payload) {
    if (!isValid(payload)) {
      return;
    }
    userNodeRepository.upsertUser(payload.getId(), payload.getFullName(), payload.getProfilePictureUrl());
    log.info("Upserted user node: id={}", payload.getId());
  }

  private void handleDelete(UserPayload payload) {
    if (!isValid(payload)) {
      return;
    }
    userNodeRepository.deleteUserById(payload.getId());
    log.info("Deleted user node: id={}", payload.getId());
  }

  private boolean isValid(UserPayload payload) {
    return Objects.nonNull(payload) && Objects.nonNull(payload.getId());
  }
}
