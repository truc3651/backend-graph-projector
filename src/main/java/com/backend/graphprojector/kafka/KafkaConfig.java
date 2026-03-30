package com.backend.graphprojector.kafka;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.support.TopicPartitionOffset;

import com.backend.graphprojector.kafka.settings.KafkaBootstrapServersProvider;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Configuration
@RequiredArgsConstructor
public class KafkaConfig {
  private final KafkaProperties kafkaProperties;
  private final KafkaBootstrapServersProvider bootstrapServersProvider;
  private final KafkaEventProperties kafkaEventProperties;

  @Bean
  public ConsumerFactory<String, String> consumerFactory() {
    Map<String, Object> props = new HashMap<>(kafkaProperties.buildConsumerProperties());
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServersProvider.provide());
    return new DefaultKafkaConsumerFactory<>(props);
  }

  @Bean
  public KafkaMessageListenerContainer<String, String> messageListenerContainer(
      ConsumerFactory<String, String> consumerFactory, KafkaConsumer kafkaConsumer) {
    KafkaEventProperties.Topics topics = kafkaEventProperties.getTopics();

    ContainerProperties containerProperties = new ContainerProperties(
      topics.getUsers(),
      topics.getFriendRequests(),
      topics.getFollows(),
      topics.getUnfollows(),
      topics.getBlocks(),
      topics.getUnblocks()
    );

    containerProperties.setMessageListener(kafkaConsumer);
    containerProperties.setAckMode(ContainerProperties.AckMode.RECORD);

    return new KafkaMessageListenerContainer<>(consumerFactory, containerProperties);
  }
}
