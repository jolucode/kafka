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

@Service
public class MessageService {

    private static final Logger logger = LoggerFactory.getLogger(MessageService.class);

    private final KafkaMessageRepository kafkaMessageRepository;

    @Value("${kafka.topic.name:kafka-topic}")
    private String defaultTopic;

    public MessageService(KafkaMessageRepository kafkaMessageRepository) {
        this.kafkaMessageRepository = kafkaMessageRepository;
    }

    public String sendMessage(String message) {
        return sendMessageToTopic(defaultTopic, message);
    }

    public String sendMessageToTopic(String topic, String message) {
        try {
            CompletableFuture<SendResult<String, String>> future = kafkaMessageRepository.sendMessage(topic, message);
            
            SendResult<String, String> result = future.get(10, TimeUnit.SECONDS);
            
            logger.info("Message delivered to topic {} partition {} at offset {}", 
                    topic, 
                    result.getRecordMetadata().partition(), 
                    result.getRecordMetadata().offset());
            
            return "Message sent successfully to topic " + topic + " with offset " + result.getRecordMetadata().offset();
        } catch (InterruptedException | ExecutionException | TimeoutException e) {
            logger.error("Error sending message: {}", e.getMessage());
            Thread.currentThread().interrupt();
            return "Failed to send message: " + e.getMessage();
        }
    }
}
