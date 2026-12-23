package dev.ledger;

import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.stereotype.Component;
import org.springframework.util.backoff.FixedBackOff;

@Component
class TransferAudit {
    private static final String TOPIC = "ledger.transfers";
    private final JdbcClient db;

    TransferAudit(JdbcClient db) {
        this.db = db;
    }

    @KafkaListener(topics = TOPIC)
    void receive(ConsumerRecord<String, String> record) {
        String value = record.value();
        UUID id = value == null ? null : UUID.fromString(value);
        if (id == null || !value.equals(record.key()) || !id.toString().equalsIgnoreCase(value)) {
            throw new IllegalArgumentException("Expected matching transfer UUID key and value");
        }

        // A replay after a database commit but before offset acknowledgement is harmless.
        db.sql("INSERT INTO receipts (transfer_id) VALUES (?) ON CONFLICT (transfer_id) DO NOTHING")
                .param(id).update();
    }

    @Bean
    static DefaultErrorHandler auditErrorHandler(KafkaTemplate<String, String> kafka) {
        var recoverer = new DeadLetterPublishingRecoverer(kafka,
                (record, error) -> new TopicPartition(TOPIC + ".DLT", -1));
        recoverer.setFailIfSendResultIsError(true);
        var handler = new DefaultErrorHandler(recoverer, new FixedBackOff(1000, 3));
        // The outbox only publishes committed transfers, so a missing foreign key is invalid.
        handler.addNotRetryableExceptions(IllegalArgumentException.class, DataIntegrityViolationException.class);
        return handler;
    }
}
