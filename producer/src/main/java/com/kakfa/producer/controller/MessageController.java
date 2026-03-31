package com.kakfa.producer.controller;

import com.kakfa.producer.dto.MessageDto;
import com.kakfa.producer.service.MessageService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/messages")
public class MessageController {

    private static final Logger logger = LoggerFactory.getLogger(MessageController.class);

    private final MessageService messageService;

    public MessageController(MessageService messageService) {
        this.messageService = messageService;
    }

    @PostMapping("/send")
    public ResponseEntity<String> sendMessage(@RequestBody MessageDto messageDto) {
        logger.info("Received request to send message: {}", messageDto.getContent());
        
        String topic = messageDto.getTopic() != null ? messageDto.getTopic() : "kafka-topic";
        String strategy = messageDto.getPartitionStrategy() != null ? messageDto.getPartitionStrategy() : "ROUND_ROBIN";
        
        MessageService.PartitionStrategy partitionStrategy;
        try {
            partitionStrategy = MessageService.PartitionStrategy.valueOf(strategy.toUpperCase());
        } catch (IllegalArgumentException e) {
            partitionStrategy = MessageService.PartitionStrategy.ROUND_ROBIN;
        }
        
        String result = messageService.sendMessageWithStrategy(topic, messageDto.getKey(), messageDto.getContent(), partitionStrategy);
        
        return ResponseEntity.ok(result);
    }

    @PostMapping("/send/{topic}")
    public ResponseEntity<String> sendMessageToTopic(@PathVariable String topic, 
                                                      @RequestBody MessageDto messageDto) {
        logger.info("Received request to send message to topic {}: {}", topic, messageDto.getContent());
        
        String strategy = messageDto.getPartitionStrategy() != null ? messageDto.getPartitionStrategy() : "ROUND_ROBIN";
        
        MessageService.PartitionStrategy partitionStrategy;
        try {
            partitionStrategy = MessageService.PartitionStrategy.valueOf(strategy.toUpperCase());
        } catch (IllegalArgumentException e) {
            partitionStrategy = MessageService.PartitionStrategy.ROUND_ROBIN;
        }
        
        String result = messageService.sendMessageWithStrategy(topic, messageDto.getKey(), messageDto.getContent(), partitionStrategy);
        
        return ResponseEntity.ok(result);
    }

    @PostMapping("/send-with-key/{topic}/{key}")
    public ResponseEntity<String> sendMessageWithKey(@PathVariable String topic, 
                                                      @PathVariable String key,
                                                      @RequestBody MessageDto messageDto) {
        logger.info("Received request to send message to topic {} with key {}: {}", topic, key, messageDto.getContent());
        
        String result = messageService.sendMessageWithKey(topic, key, messageDto.getContent());
        
        return ResponseEntity.ok(result);
    }

    @GetMapping("/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("Producer service is running");
    }
}
