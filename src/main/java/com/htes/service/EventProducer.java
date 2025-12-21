package com.htes.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.Random;
import java.util.UUID;

@Service
@Slf4j
public class EventProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public EventProducer(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendEvent(String userId) {
        log.debug("Creating event for userId={}", userId);
        String eventId = UUID.randomUUID().toString();
        String eventJson = String.format("{\"eventId\":\"%s\",\"userId\":\"%s\",\"amount\":%d}",
                eventId, userId, new Random().nextInt(1000));

        kafkaTemplate.send("events", userId, eventJson);
    }

    @Scheduled(fixedRate = 1000)
    public void produceEvents() {
        log.debug("Scheduled event producer triggered");
        sendEvent("user-" + new Random().nextInt(100));
    }

}
