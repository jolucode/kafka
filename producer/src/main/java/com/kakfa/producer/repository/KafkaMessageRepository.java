package com.kakfa.producer.repository;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Repository;

import java.util.concurrent.CompletableFuture;

@Repository
public class KafkaMessageRepository {

    private static final Logger logger = LoggerFactory.getLogger(KafkaMessageRepository.class);

    private final KafkaTemplate<String, String> kafkaTemplate;

    public KafkaMessageRepository(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public CompletableFuture<SendResult<String, String>> sendMessage(String topic, String message) {
        return sendMessageWithKey(topic, null, message);
    }

    public CompletableFuture<SendResult<String, String>> sendMessageWithKey(String topic, String key, String message) {
        logger.info("Sending message to topic {} with key {}: {}", topic, key, message);

        CompletableFuture<SendResult<String, String>> future;

        if (key != null && !key.isEmpty()) {
            future = kafkaTemplate.send(topic, key, message);
        } else {
            // Sin key: Kafka usa round-robin para distribuir entre particiones
            future = kafkaTemplate.send(topic, message);
        }

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                logger.info("Message sent successfully to topic {} partition {} with offset {}",
                        topic,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            } else {
                logger.error("Failed to send message to topic {}: {}", topic, ex.getMessage());
            }
        });

        return future;
    }
}
