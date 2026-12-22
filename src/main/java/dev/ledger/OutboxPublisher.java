package dev.ledger;

import io.micrometer.core.instrument.MeterRegistry;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.common.KafkaException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

@Component
class OutboxPublisher {
    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private final JdbcClient db;
    private final TransactionTemplate tx;
    private final KafkaTemplate<String, String> kafka;
    private final MeterRegistry meters;

    OutboxPublisher(JdbcClient db, TransactionTemplate tx, KafkaTemplate<String, String> kafka,
                    MeterRegistry meters) {
        this.db = db;
        this.tx = tx;
        this.kafka = kafka;
        this.meters = meters;
    }

    @Scheduled(fixedDelay = 100)
    void publish() {
        // Each send holds only its own outbox row lock until the broker acknowledges it.
        for (int i = 0; i < 50 && !Thread.currentThread().isInterrupted(); i++) {
            if (!Boolean.TRUE.equals(tx.execute(status -> publishNext()))) return;
        }
    }

    private boolean publishNext() {
        var pending = db.sql("""
                SELECT transfer_id FROM outbox
                WHERE published_at IS NULL AND next_attempt <= now()
                ORDER BY next_attempt, transfer_id LIMIT 1 FOR UPDATE SKIP LOCKED
                """).query(UUID.class).optional();
        if (pending.isEmpty()) return false;

        UUID id = pending.get();
        try {
            kafka.send("ledger.transfers", id.toString(), id.toString()).get(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (ExecutionException | TimeoutException | KafkaException |
                 org.springframework.kafka.KafkaException | IllegalStateException e) {
            db.sql("""
                    UPDATE outbox SET attempts = attempts + 1,
                        next_attempt = clock_timestamp() + (1 << least(attempts, 6)) * interval '1 second'
                    WHERE transfer_id = ?
                    """).param(id).update();
            meters.counter("ledger.publish.failures").increment();
            log.warn("Could not publish transfer {}", id, e);
            return false;
        }
        // A crash before commit can replay this same transfer ID.
        db.sql("UPDATE outbox SET published_at = clock_timestamp() WHERE transfer_id = ?")
                .param(id).update();
        return true;
    }
}
