package com.backend.graphprojector.config;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.kafka.receiver.ReceiverOptions;

@Slf4j
@Configuration
@RequiredArgsConstructor
public class KafkaConfig {
  private final KafkaProperties kafkaProperties;
  private final CdcConfig cdcConfig;

  @Bean
  public ReceiverOptions<String, String> receiverOptions() {
    Map<String, Object> props = new HashMap<>();
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProperties.getBootstrapServers());
    props.put(ConsumerConfig.GROUP_ID_CONFIG, kafkaProperties.getConsumer().getGroupId());
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);

    int partitionIndex = cdcConfig.getPartition().getIndex();
    log.info("Configuring Kafka consumer for partition index: {}", partitionIndex);

    List<TopicPartition> assignments = buildAssignments(partitionIndex);
    log.info("Assigned topic-partitions: {}", assignments);

    return ReceiverOptions.<String, String>create(props)
        .commitInterval(Duration.ofSeconds(5))
        .commitBatchSize(100)
        .assignment(assignments);
  }

  private List<TopicPartition> buildAssignments(int partitionIndex) {
    CdcConfig.Topics topics = cdcConfig.getTopics();
    return List.of(
        new TopicPartition(topics.getUsers(), partitionIndex),
        new TopicPartition(topics.getFriendRequests(), partitionIndex),
        new TopicPartition(topics.getFollows(), partitionIndex),
        new TopicPartition(topics.getBlocks(), partitionIndex));
  }
}
