package com.backend.graphprojector.kafka;

import java.time.Duration;
import java.util.Objects;

import org.springframework.stereotype.Component;

import com.backend.graphprojector.cdc.handler.BlockEventHandler;
import com.backend.graphprojector.cdc.handler.CdcEventHandler;
import com.backend.graphprojector.cdc.handler.DefaultEventHandler;
import com.backend.graphprojector.cdc.handler.FollowEventHandler;
import com.backend.graphprojector.cdc.handler.FriendRequestEventHandler;
import com.backend.graphprojector.cdc.handler.UnblockEventHandler;
import com.backend.graphprojector.cdc.handler.UnfollowEventHandler;
import com.backend.graphprojector.cdc.handler.UserEventHandler;
import com.backend.graphprojector.cdc.model.payload.BlockPayload;
import com.backend.graphprojector.cdc.model.payload.FollowPayload;
import com.backend.graphprojector.cdc.model.payload.FriendRequestPayload;
import com.backend.graphprojector.cdc.model.payload.UnblockPayload;
import com.backend.graphprojector.cdc.model.payload.UnfollowPayload;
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
public class Consumer {
  private final ReceiverOptions<String, String> receiverOptions;
  private final CdcConfig cdcConfig;
  private final EventParser eventParser;
  private final UserEventHandler userEventHandler;
  private final FriendRequestEventHandler friendRequestEventHandler;
  private final FollowEventHandler followEventHandler;
  private final UnfollowEventHandler unfollowEventHandler;
  private final BlockEventHandler blockEventHandler;
  private final UnblockEventHandler unblockEventHandler;

  private Disposable subscription;

  @PostConstruct
  public void start() {
    int partitionIndex = cdcConfig.getPartition().getIndex();

    subscription =
        KafkaReceiver.create(receiverOptions)
            .receive()
            .concatMap(this::processRecord)
            .subscribe(
                null,
                error ->
                    log.error("Consumer flux terminated for partition {}", partitionIndex, error));

    log.info("CDC consumer started — partition: {}", partitionIndex);
  }

  @PreDestroy
  public void stop() {
    if (Objects.nonNull(subscription) && !subscription.isDisposed()) {
      subscription.dispose();
      log.info("CDC consumer stopped");
    }
  }

  private Mono<Void> processRecord(ReceiverRecord<String, String> record) {
    String topic = record.topic();
    String key = record.key();
    int partition = record.partition();
    long offset = record.offset();
    CdcConfig.Retry retryConfig = cdcConfig.getRetry();

    return routeToHandler(topic, record.value())
        .doOnSuccess(
            v ->
                log.info(
                    "Processed CDC event — topic: {}, partition: {}, offset: {}, key: {}",
                    topic,
                    partition,
                    offset,
                    key))
        .retryWhen(
            Retry.backoff(
                    retryConfig.getMaxAttempts(),
                    Duration.ofSeconds(retryConfig.getInitialBackoffSeconds()))
                .maxBackoff(Duration.ofSeconds(retryConfig.getMaxBackoffSeconds()))
                .jitter(retryConfig.getJitter())
                .filter(this::isRetryable)
                .doBeforeRetry(
                    signal ->
                        log.warn(
                            "Retrying CDC event — topic: {}, partition: {}, offset: {}, attempt:"
                                + " {}/{}, error: {}",
                            topic,
                            partition,
                            offset,
                            signal.totalRetries() + 1,
                            retryConfig.getMaxAttempts(),
                            signal.failure().getMessage())))
        .doOnSuccess(v -> record.receiverOffset().acknowledge());
  }

  private Mono<Void> routeToHandler(String topic, String value) {
    CdcConfig.Topics topics = cdcConfig.getTopics();

    if (topic.equals(topics.getUsers())) {
      return processCdcEvent(value, UserPayload.class, userEventHandler);
    }
    if (topic.equals(topics.getFriendRequests())) {
      return processCdcEvent(value, FriendRequestPayload.class, friendRequestEventHandler);
    }
    if (topic.equals(topics.getFollows())) {
      return processDefaultEvent(value, FollowPayload.class, followEventHandler);
    }
    if (topic.equals(topics.getUnfollows())) {
      return processDefaultEvent(value, UnfollowPayload.class, unfollowEventHandler);
    }
    if (topic.equals(topics.getBlocks())) {
      return processDefaultEvent(value, BlockPayload.class, blockEventHandler);
    }
    if (topic.equals(topics.getUnblocks())) {
      return processDefaultEvent(value, UnblockPayload.class, unblockEventHandler);
    }

    return Mono.empty();
  }

  private <T> Mono<Void> processDefaultEvent(
      String value, Class<T> payloadClass, DefaultEventHandler<T> handler) {
    return Mono.fromCallable(() -> eventParser.parseDefaultEvent(value, payloadClass))
        .flatMap(
            payload -> {
              if (Objects.isNull(payload)) {
                return Mono.empty();
              }
              return handler.handle(payload);
            });
  }

  private <T> Mono<Void> processCdcEvent(
      String value, Class<T> payloadClass, CdcEventHandler<T> handler) {
    return Mono.fromCallable(() -> eventParser.parseCdcEvent(value, payloadClass))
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
