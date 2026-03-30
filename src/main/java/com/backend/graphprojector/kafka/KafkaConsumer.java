package com.backend.graphprojector.kafka;

import java.util.Objects;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.stereotype.Component;

import com.backend.graphprojector.cdc.handler.BlockEventHandler;
import com.backend.graphprojector.cdc.handler.CdcEventHandler;
import com.backend.graphprojector.cdc.handler.DefaultEventHandler;
import com.backend.graphprojector.cdc.handler.FollowEventHandler;
import com.backend.graphprojector.cdc.handler.FriendRequestEventHandler;
import com.backend.graphprojector.cdc.handler.UnblockEventHandler;
import com.backend.graphprojector.cdc.handler.UnfollowEventHandler;
import com.backend.graphprojector.cdc.handler.UserEventHandler;
import com.backend.graphprojector.cdc.model.BaseEvent;
import com.backend.graphprojector.cdc.model.payload.BlockPayload;
import com.backend.graphprojector.cdc.model.payload.FollowPayload;
import com.backend.graphprojector.cdc.model.payload.FriendRequestPayload;
import com.backend.graphprojector.cdc.model.payload.UnblockPayload;
import com.backend.graphprojector.cdc.model.payload.UnfollowPayload;
import com.backend.graphprojector.cdc.model.payload.UserPayload;
import com.backend.graphprojector.utils.EventParser;
import com.fasterxml.jackson.core.type.TypeReference;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaConsumer implements MessageListener<String, String> {
  private final KafkaEventProperties kafkaEventProperties;
  private final EventParser eventParser;
  private final UserEventHandler userEventHandler;
  private final FriendRequestEventHandler friendRequestEventHandler;
  private final FollowEventHandler followEventHandler;
  private final UnfollowEventHandler unfollowEventHandler;
  private final BlockEventHandler blockEventHandler;
  private final UnblockEventHandler unblockEventHandler;

  @Override
  public void onMessage(ConsumerRecord<String, String> record) {
    String topic = record.topic();
    String key = record.key();
    int partition = record.partition();
    long offset = record.offset();
    try {
      routeToHandler(topic, record.value());
      log.info(
          "Processed event — topic: {}, partition: {}, offset: {}, key: {}",
          topic,
          partition,
          offset,
          key);
    } catch (Exception error) {
      log.error(
          "Failed to process event — topic: {}, partition: {}, offset: {}, key: {}",
          topic,
          partition,
          offset,
          key,
          error);
      throw error;
    }
  }

  private void routeToHandler(String topic, String value) {
    KafkaEventProperties.Topics topics = kafkaEventProperties.getTopics();

    if (topic.equals(topics.getUsers())) {
      processCdcEvent(value, UserPayload.class, userEventHandler);
      return;
    }
    if (topic.equals(topics.getFriendRequests())) {
      processCdcEvent(value, FriendRequestPayload.class, friendRequestEventHandler);
      return;
    }
    if (topic.equals(topics.getFollows())) {
      processDefaultEvent(value, followEventHandler);
      return;
    }
    if (topic.equals(topics.getUnfollows())) {
      processDefaultEvent(value, unfollowEventHandler);
      return;
    }
    if (topic.equals(topics.getBlocks())) {
      processDefaultEvent(value, blockEventHandler);
      return;
    }
    if (topic.equals(topics.getUnblocks())) {
      processDefaultEvent(value, unblockEventHandler);
    }
  }

  private <T> void processDefaultEvent(
      String value, DefaultEventHandler<T> handler) {
    BaseEvent<T> event = eventParser.parseDefaultEvent(value, handler.getEventType());
    T payload = event.getPayload();
    System.out.println(">>payload " + payload);
    if (Objects.nonNull(payload)) {
      handler.handle(payload);
    }
  }

  private <T> void processCdcEvent(
      String value, Class<T> payloadClass, CdcEventHandler<T> handler) {
    var envelope = eventParser.parseCdcEvent(value, payloadClass);
    if (Objects.nonNull(envelope)) {
      handler.handle(envelope);
    }
  }
}
