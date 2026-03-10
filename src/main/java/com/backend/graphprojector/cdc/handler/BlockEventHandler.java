package com.backend.graphprojector.cdc.handler;

import java.util.Objects;

import org.springframework.stereotype.Component;

import com.backend.graphprojector.cdc.model.payload.BlockPayload;
import com.backend.graphprojector.repository.UserNodeRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

@Slf4j
@Component
@RequiredArgsConstructor
public class BlockEventHandler implements DefaultEventHandler<BlockPayload> {
  private final UserNodeRepository userNodeRepository;

  @Override
  public Mono<Void> handle(BlockPayload payload) {
    if (!isValid(payload)) {
      return Mono.empty();
    }
    return userNodeRepository
        .createBlock(payload.getUserId(), payload.getBlockedId())
        .doOnSuccess(
            v -> log.info("Created block: {} -> {}", payload.getUserId(), payload.getBlockedId()));
  }

  private boolean isValid(BlockPayload payload) {
    return Objects.nonNull(payload)
        && Objects.nonNull(payload.getUserId())
        && Objects.nonNull(payload.getBlockedId());
  }
}
