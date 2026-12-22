package dev.ledger;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class LedgerTest {
    @Test
    void contentionIsBoundedAndReported() {
        var tx = mock(TransactionTemplate.class);
        when(tx.execute(any())).thenThrow(new OptimisticLockingFailureException("stale"));
        var metrics = new SimpleMeterRegistry();
        var ledger = new Ledger(null, tx, metrics);
        var request = new Ledger.Transfer(UUID.randomUUID(), UUID.randomUUID(), 1);
        assertThatThrownBy(() -> ledger.transfer("alice", "key", request))
            .isInstanceOf(ResponseStatusException.class).hasMessageContaining("503");
        verify(tx, times(4)).execute(any());
        assertThat(metrics.counter("ledger.conflicts").count()).isEqualTo(4);
    }
}
