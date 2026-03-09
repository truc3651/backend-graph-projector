package com.backend.graphprojector.kafka;

import java.time.Duration;
import java.util.Objects;

import org.springframework.stereotype.Component;

import com.backend.graphprojector.cdc.handler.BlockEventHandler;
import com.backend.graphprojector.cdc.handler.CdcEventHandler;
import com.backend.graphprojector.cdc.handler.FollowEventHandler;
import com.backend.graphprojector.cdc.handler.FriendRequestEventHandler;
import com.backend.graphprojector.cdc.handler.UserEventHandler;
import com.backend.graphprojector.cdc.model.payload.BlockPayload;
import com.backend.graphprojector.cdc.model.payload.FollowPayload;
import com.backend.graphprojector.cdc.model.payload.FriendRequestPayload;
import com.backend.graphprojector.cdc.model.payload.UserPayload;
import com.backend.graphprojector.config.CdcConfig;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverOptions;
import reactor.kafka.receiver.ReceiverRecord;
import reactor.util.retry.Retry;

@Slf4j
@Component
@RequiredArgsConstructor
public class CdcConsumer {
  private final ReceiverOptions<String, String> receiverOptions;
  private final CdcConfig cdcConfig;
  private final CdcEventParser eventParser;
  private final UserEventHandler userEventHandler;
  private final FriendRequestEventHandler friendRequestEventHandler;
  private final FollowEventHandler followEventHandler;
  private final BlockEventHandler blockEventHandler;

  private Disposable subscription;

  @PostConstruct
  public void start() {
    subscription =
        KafkaReceiver.create(receiverOptions)
            .receive()
            .flatMap(this::processRecord, 16)
            .subscribe();
    log.info("Reactive CDC consumer started");
  }

  @PreDestroy
  public void stop() {
    if (subscription != null && !subscription.isDisposed()) {
      subscription.dispose();
      log.info("Reactive CDC consumer stopped");
    }
  }

  private Mono<Void> processRecord(ReceiverRecord<String, String> record) {
    String topic = record.topic();
    String key = record.key();
    String value = record.value();

    return routeToHandler(topic, value)
        .doOnSuccess(
            v -> log.info("Successfully processed CDC event - topic: {}, key: {}", topic, key))
        .retryWhen(
            Retry.backoff(3, Duration.ofSeconds(1))
                .filter(this::isRetryable)
                .doBeforeRetry(
                    signal ->
                        log.warn("Retrying CDC event processing - topic: {}, key: {}", topic, key)))
        .doOnError(
            e -> log.error("Failed to process CDC event - topic: {}, key: {}", topic, key, e))
        .onErrorResume(e -> Mono.empty())
        .doFinally(signal -> record.receiverOffset().acknowledge());
  }

  private Mono<Void> routeToHandler(String topic, String value) {
    CdcConfig.Topics topics = cdcConfig.getTopics();

    if (topic.equals(topics.getUsers())) {
      return processEvent(value, UserPayload.class, userEventHandler);
    }
    if (topic.equals(topics.getFriendRequests())) {
      return processEvent(value, FriendRequestPayload.class, friendRequestEventHandler);
    }
    if (topic.equals(topics.getFollows())) {
      return processEvent(value, FollowPayload.class, followEventHandler);
    }
    if (topic.equals(topics.getBlocks())) {
      return processEvent(value, BlockPayload.class, blockEventHandler);
    }

    log.warn("Unknown topic: {}", topic);
    return Mono.empty();
  }

  private <T> Mono<Void> processEvent(
      String value, Class<T> payloadClass, CdcEventHandler<T> handler) {
    return Mono.fromCallable(() -> eventParser.parse(value, payloadClass))
        .flatMap(
            envelope -> {
              if (Objects.isNull(envelope)) {
                return Mono.empty();
              }
              return handler.handle(envelope);
            });
  }

  private boolean isRetryable(Throwable throwable) {
    return !(throwable instanceof IllegalArgumentException)
        && !(throwable instanceof com.fasterxml.jackson.core.JsonParseException);
  }
}
