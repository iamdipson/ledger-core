package dev.ledger;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

@SuppressWarnings("unchecked")
class OutboxPublisherTest {
    private final JdbcClient db = mock(JdbcClient.class);
    private final KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final UUID id = UUID.randomUUID();
    private final JdbcClient.StatementSpec update = mock(JdbcClient.StatementSpec.class, RETURNS_SELF);
    private final OutboxPublisher publisher;

    OutboxPublisherTest() {
        var tx = mock(TransactionTemplate.class);
        when(tx.execute(any())).thenAnswer(call ->
                call.<TransactionCallback<Boolean>>getArgument(0).doInTransaction(new SimpleTransactionStatus()));
        var select = mock(JdbcClient.StatementSpec.class);
        JdbcClient.MappedQuerySpec<UUID> rows = mock(JdbcClient.MappedQuerySpec.class);
        when(db.sql(startsWith("SELECT"))).thenReturn(select);
        when(select.query(UUID.class)).thenReturn(rows);
        when(rows.optional()).thenReturn(Optional.of(id), Optional.empty());
        when(db.sql(startsWith("UPDATE"))).thenReturn(update);
        publisher = new OutboxPublisher(db, tx, kafka, meters);
    }

    @Test
    void marksAcknowledgedTransferAndStopsWhenEmpty() {
        when(kafka.send("ledger.transfers", id.toString(), id.toString()))
                .thenReturn(CompletableFuture.completedFuture(null));
        publisher.publish();
        verify(db).sql(contains("SET published_at"));
        verify(update).param(id);
        verify(update).update();
        verify(db, times(2)).sql(startsWith("SELECT"));
    }

    @Test
    void failedDeliveryRemainsPendingForRetry() {
        when(kafka.send("ledger.transfers", id.toString(), id.toString()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("offline")));
        publisher.publish();
        verify(db, never()).sql(contains("SET published_at"));
        verify(db).sql(contains("next_attempt ="));
        verify(update).param(id);
        verify(update).update();
        assertThat(meters.counter("ledger.publish.failures").count()).isEqualTo(1);
    }
}
