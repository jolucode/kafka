package com.kakfa.producer.service;

import com.kakfa.producer.repository.KafkaMessageRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

@Service
public class MessageService {

    private static final Logger logger = LoggerFactory.getLogger(MessageService.class);

    private final KafkaMessageRepository kafkaMessageRepository;

    @Value("${kafka.topic.name:kafka-topic}")
    private String defaultTopic;

    private final AtomicInteger roundRobinCounter = new AtomicInteger(0);

    public MessageService(KafkaMessageRepository kafkaMessageRepository) {
        this.kafkaMessageRepository = kafkaMessageRepository;
    }

    public String sendMessage(String message) {
        return sendMessageToTopic(defaultTopic, message);
    }

    public String sendMessageToTopic(String topic, String message) {
        return sendMessageWithStrategy(topic, null, message, PartitionStrategy.ROUND_ROBIN);
    }

    public String sendMessageWithKey(String topic, String key, String message) {
        return sendMessageWithStrategy(topic, key, message, PartitionStrategy.KEY_BASED);
    }

    public String sendMessageWithStrategy(String topic, String key, String message, PartitionStrategy strategy) {
        try {
            String actualKey = switch (strategy) {
                case ROUND_ROBIN -> String.valueOf(roundRobinCounter.getAndIncrement());
                case KEY_BASED -> key;
                case RANDOM -> String.valueOf((int) (Math.random() * 1000));
                case HASH -> message != null ? String.valueOf(Math.abs(message.hashCode())) : null;
            };

            CompletableFuture<SendResult<String, String>> future =
                    kafkaMessageRepository.sendMessageWithKey(topic, actualKey, message);

            SendResult<String, String> result = future.get(10, TimeUnit.SECONDS);

            logger.info("Message delivered to topic {} partition {} at offset {}",
                    topic,
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());

            return "Message sent successfully to topic " + topic +
                    " partition " + result.getRecordMetadata().partition() +
                    " with offset " + result.getRecordMetadata().offset();
        } catch (InterruptedException | ExecutionException | TimeoutException e) {
            logger.error("Error sending message: {}", e.getMessage());
            Thread.currentThread().interrupt();
            return "Failed to send message: " + e.getMessage();
        }
    }

    public enum PartitionStrategy {
        ROUND_ROBIN,
        KEY_BASED,
        RANDOM,
        HASH
    }
}
