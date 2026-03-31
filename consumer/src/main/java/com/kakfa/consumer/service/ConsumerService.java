package com.kakfa.consumer.service;

import com.kakfa.consumer.dto.MessageDto;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class ConsumerService {

    private static final Logger logger = LoggerFactory.getLogger(ConsumerService.class);

    public void processMessage(MessageDto messageDto) {
        logger.info("==========================================");
        logger.info("Processing received message");
        logger.info("Content: {}", messageDto.getContent());
        logger.info("Topic: {}", messageDto.getTopic());
        logger.info("Partition: {}", messageDto.getPartition());
        logger.info("Offset: {}", messageDto.getOffset());
        logger.info("Received at: {}", messageDto.getReceivedAt());
        logger.info("==========================================");
        
        // Aquí puedes agregar lógica adicional de procesamiento
        // como guardar en base de datos, enviar notificaciones, etc.
    }
}
