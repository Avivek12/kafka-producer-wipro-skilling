package com.kafkademo.producer.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.Map;

@Service
public class KafkaProducerService {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public KafkaProducerService(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendMessage(String operation, Map<String, Object> data) throws Exception {
        data.put("operation", operation);
        String jsonMessage = objectMapper.writeValueAsString(data);
        kafkaTemplate.send("uber-ride-topic", jsonMessage);
        System.out.println("Sent message: " + jsonMessage);
    }
}
