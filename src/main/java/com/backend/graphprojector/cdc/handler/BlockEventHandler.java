package com.backend.graphprojector.cdc.handler;

import java.util.Objects;

import org.springframework.stereotype.Component;

import com.backend.graphprojector.cdc.model.CdcEnvelope;
import com.backend.graphprojector.cdc.model.payload.BlockPayload;
import com.backend.graphprojector.repository.UserNodeRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

@Slf4j
@Component
@RequiredArgsConstructor
public class BlockEventHandler implements CdcEventHandler<BlockPayload> {
  private final UserNodeRepository userNodeRepository;

  @Override
  public Mono<Void> handle(CdcEnvelope<BlockPayload> envelope) {
    if (envelope.isCreate()) {
      return handleCreate(envelope.getAfter());
    }
    if (envelope.isDelete()) {
      return handleDelete(envelope.getBefore());
    }
    return Mono.empty();
  }

  private Mono<Void> handleCreate(BlockPayload payload) {
    if (!isValid(payload)) {
      return Mono.empty();
    }
    return userNodeRepository
        .createBlock(payload.getBlockerId(), payload.getBlockedId(), payload.getReason())
        .doOnSuccess(
            v ->
                log.info(
                    "Created block: {} -> {}", payload.getBlockerId(), payload.getBlockedId()));
  }

  private Mono<Void> handleDelete(BlockPayload payload) {
    if (!isValid(payload)) {
      return Mono.empty();
    }
    return userNodeRepository
        .deleteBlock(payload.getBlockerId(), payload.getBlockedId())
        .doOnSuccess(
            v ->
                log.info(
                    "Deleted block: {} -> {}", payload.getBlockerId(), payload.getBlockedId()));
  }

  private boolean isValid(BlockPayload payload) {
    return Objects.nonNull(payload)
        && Objects.nonNull(payload.getBlockerId())
        && Objects.nonNull(payload.getBlockedId());
  }

  @Override
  public Class<BlockPayload> getPayloadClass() {
    return BlockPayload.class;
  }
}
