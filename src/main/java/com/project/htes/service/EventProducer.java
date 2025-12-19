package com.project.htes.service;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.Random;
import java.util.UUID;

@Service
public class EventProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public EventProducer(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendEvent(String userId) {
        String eventId = UUID.randomUUID().toString();
        String eventJson = String.format("{\"eventId\":\"%s\",\"userId\":\"%s\",\"amount\":%d}",
                eventId, userId, new Random().nextInt(1000));

        kafkaTemplate.send("events", userId, eventJson);
    }

    @Scheduled(fixedRate = 1000)
    public void produceEvents() {
        sendEvent("user-" + new Random().nextInt(100));
    }

}
