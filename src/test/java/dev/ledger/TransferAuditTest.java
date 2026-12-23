package dev.ledger;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.SendResult;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@SuppressWarnings("unchecked")
class TransferAuditTest {
    private final JdbcClient db = mock(JdbcClient.class);
    private final TransferAudit audit = new TransferAudit(db);
    private final UUID id = UUID.randomUUID();
    private final KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
    private final MessageListenerContainer container = mock(MessageListenerContainer.class);

    private ConsumerRecord<String, String> event(String value) {
        return new ConsumerRecord<>("ledger.transfers", 0, 1L, id.toString(), value);
    }

    @Test
    void replayOnlyAttemptsAnIdempotentReceiptInsert() {
        var insert = mock(JdbcClient.StatementSpec.class);
        String sql = "INSERT INTO receipts (transfer_id) VALUES (?) ON CONFLICT (transfer_id) DO NOTHING";
        when(db.sql(sql)).thenReturn(insert);
        when(insert.param(id)).thenReturn(insert);
        when(insert.update()).thenReturn(1, 0);

        audit.receive(event(id.toString()));
        audit.receive(event(id.toString()));

        verify(db, times(2)).sql(sql);
        verify(insert, times(2)).update();
        verifyNoMoreInteractions(db);
    }

    @Test
    void rejectsMissingOrMismatchedValuesBeforeWriting() {
        assertThrows(IllegalArgumentException.class, () -> audit.receive(event(null)));
        assertThrows(IllegalArgumentException.class, () -> audit.receive(event(UUID.randomUUID().toString())));
        verifyNoInteractions(db);
    }

    @Test
    void malformedUuidGoesStraightToDeadLetterTopic() {
        var record = event("invalid");
        var failure = assertThrows(IllegalArgumentException.class, () -> audit.receive(record));
        var handler = TransferAudit.auditErrorHandler(kafka);
        when(kafka.send(any(ProducerRecord.class))).thenReturn(
                CompletableFuture.completedFuture(mock(SendResult.class)));
        assertTrue(handler.handleOne(failure, record, null, container));
        verify(kafka).send(argThat((ProducerRecord<String, String> r) ->
                r.topic().equals("ledger.transfers.DLT") && r.value().equals("invalid")));
    }

    @Test
    void retriesTransientFailuresAndDoesNotAcknowledgeFailedRecovery() {
        var record = event(id.toString());
        var failure = new TransientDataAccessResourceException("offline");
        var handler = TransferAudit.auditErrorHandler(kafka);
        when(container.isRunning()).thenReturn(true);
        when(kafka.send(any(ProducerRecord.class))).thenReturn(
                CompletableFuture.failedFuture(new IllegalStateException("broker down")));
        for (int i = 0; i < 3; i++) {
            assertFalse(handler.handleOne(failure, record, null, container));
        }
        verify(kafka, never()).send(any(ProducerRecord.class));
        assertFalse(handler.handleOne(failure, record, null, container));
        verify(kafka).send(any(ProducerRecord.class));
    }
}
