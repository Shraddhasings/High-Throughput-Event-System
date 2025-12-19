package com.project.htes.service;

import com.jayway.jsonpath.JsonPath;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Service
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
            String eventId = JsonPath.read(record.value(), "$.eventId");
            String userId = JsonPath.read(record.value(), "$.userId");
            Integer amount = ((Number) JsonPath.read(record.value(), "$.amount")).intValue();

            Integer count = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM events WHERE event_id = ?", Integer.class, eventId
            );
            if (count == null || count == 0) {
                jdbcTemplate.update(
                        "INSERT INTO events(event_id, user_id, amount) VALUES (?,?,?)",
                        eventId, userId, amount
                );
            }

            ack.acknowledge();

        } catch (Exception e) {
            kafkaTemplate.send("events-dlq", record.key(), record.value());
        }
    }

}
