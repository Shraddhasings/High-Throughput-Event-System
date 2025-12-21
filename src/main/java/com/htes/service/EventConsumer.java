package com.htes.service;

import com.jayway.jsonpath.JsonPath;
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
            String eventId = JsonPath.read(record.value(), "$.eventId");
            String userId = JsonPath.read(record.value(), "$.userId");
            Integer amount = ((Number) JsonPath.read(record.value(), "$.amount")).intValue();
            log.info("Processing eventId={} for userId={}", eventId, userId);

            Integer count = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM events WHERE event_id = ?", Integer.class, eventId
            );
            if (count == null || count == 0) {
                log.info("EventId={} not found in DB. Inserting new record", eventId);
                jdbcTemplate.update(
                        "INSERT INTO events(event_id, user_id, amount) VALUES (?,?,?)",
                        eventId, userId, amount
                );
            } else {
                log.warn("Duplicate event detected. eventId={} already exists", eventId);
            }

            ack.acknowledge();
            log.info("Successfully processed and acknowledged eventId={}", eventId);

        } catch (Exception e) {
            log.error(
                    "Failed to process Kafka message. Sending to DLQ. topic={}, partition={}, offset={}",
                    record.topic(), record.partition(), record.offset(), e
            );
            kafkaTemplate.send("events-dlq", record.key(), record.value());
        }
    }

}
