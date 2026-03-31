package com.kakfa.consumer.listener;

import com.kakfa.consumer.dto.MessageDto;
import com.kakfa.consumer.service.ConsumerService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
public class MessageListener {

    private static final Logger logger = LoggerFactory.getLogger(MessageListener.class);

    private final ConsumerService consumerService;

    public MessageListener(ConsumerService consumerService) {
        this.consumerService = consumerService;
    }

    @KafkaListener(topics = "${kafka.topic.name:kafka-topic}", groupId = "${spring.kafka.consumer.group-id}")
    public void listen(@Payload String message,
                       @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                       @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                       @Header(KafkaHeaders.OFFSET) long offset) {
        
        logger.info("Message received from Kafka");
        
        MessageDto messageDto = new MessageDto(message, topic, partition, offset);
        
        consumerService.processMessage(messageDto);
    }
}
