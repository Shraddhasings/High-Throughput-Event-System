package com.htes.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.htes.model.Event;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class EventConsumer {

    private final JdbcTemplate jdbcTemplate;
    private final KafkaTemplate<String, String> kafkaTemplate;

    ObjectMapper objectMapper = new ObjectMapper();

    public EventConsumer(JdbcTemplate jdbcTemplate, KafkaTemplate<String, String> kafkaTemplate) {
        this.jdbcTemplate = jdbcTemplate;
        this.kafkaTemplate = kafkaTemplate;
    }

    @KafkaListener(
            topics = "events",
            groupId = "event-consumers",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(ConsumerRecord<String, String> record, Acknowledgment ack) {
        try {
            log.debug("Received message from Kafka: topic={}, partition={}, offset={}, key={}",
                    record.topic(), record.partition(), record.offset(), record.key());
            Event event = objectMapper.readValue(record.value(), Event.class);
            log.info("Processing eventId={} for userId={}", event.getEventId(), event.getUserId());

            Integer count = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM events WHERE event_id = ?", Integer.class, event.getEventId()
            );
            if (count == null || count == 0) {
                log.info("EventId={} not found in DB. Inserting new record", event.getEventId());
                jdbcTemplate.update(
                        "INSERT INTO events(event_id, user_id, amount) VALUES (?,?,?)",
                        event.getEventId(), event.getUserId(), event.getAmount()
                );
            } else {
                log.warn("Duplicate event detected. eventId={} already exists", event.getEventId());
            }

            ack.acknowledge();
            log.info("Successfully processed and acknowledged eventId={}", event.getEventId());

        } catch (Exception e) {
            log.error(
                    "Failed to process Kafka message. Sending to DLQ. topic={}, partition={}, offset={}",
                    record.topic(), record.partition(), record.offset(), e
            );
            kafkaTemplate.send("events-dlq", record.key(), record.value());
        }
    }

}
