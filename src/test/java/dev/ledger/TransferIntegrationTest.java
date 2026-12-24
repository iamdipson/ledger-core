package dev.ledger;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.*;

@Testcontainers
class TransferIntegrationTest {
    @Container
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    private static JdbcClient db;
    private static Ledger ledger;
    private UUID source;
    private UUID destination;

    @BeforeAll
    static void setup() {
        var ds = new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        new ResourceDatabasePopulator(new ClassPathResource("db/migration/V1__ledger.sql")).execute(ds);
        db = JdbcClient.create(ds);
        ledger = new Ledger(db, new TransactionTemplate(new DataSourceTransactionManager(ds)),
                new SimpleMeterRegistry());
    }

    @BeforeEach
    void seed() {
        db.sql("TRUNCATE accounts CASCADE").update();
        source = ledger.create("alice").id();
        destination = ledger.create("bob").id();
        db.sql("UPDATE accounts SET opening_balance = 100, balance = 100 WHERE id = ?")
                .param(source).update();
    }

    private UUID send(String key, long amount) throws InterruptedException {
        return ledger.transfer("alice", key, new Ledger.Transfer(source, destination, amount));
    }

    private void assertPosted(long amount) {
        assertThat(ledger.account(source, "alice").balance()).isEqualTo(100 - amount);
        assertThat(ledger.account(destination, "bob").balance()).isEqualTo(amount);
        assertThat(db.sql("SELECT id FROM transfers").query(UUID.class).list()).hasSize(1);
        UUID id = db.sql("SELECT transfer_id FROM outbox").query(UUID.class).single();
        assertThat(db.sql("SELECT delta FROM entries WHERE transfer_id = ? AND account_id = ?")
                .params(id, source).query(Long.class).single()).isEqualTo(-amount);
        assertThat(db.sql("SELECT delta FROM entries WHERE transfer_id = ? AND account_id = ?")
                .params(id, destination).query(Long.class).single()).isEqualTo(amount);
    }

    @Test
    void postsEqualAndOppositeEntries() throws InterruptedException {
        UUID id = send("balanced", 35);
        assertThat(db.sql("SELECT transfer_id FROM outbox").query(UUID.class).single()).isEqualTo(id);
        assertPosted(35);
    }

    @Test
    void replayReturnsOriginalReceiptAndRejectsChangedAmount() throws InterruptedException {
        UUID first = send("retry", 40);
        assertThat(send("retry", 40)).isEqualTo(first);
        var conflict = catchThrowableOfType(ResponseStatusException.class, () -> send("retry", 41));
        assertThat(conflict.getStatusCode().value()).isEqualTo(409);
        assertPosted(40);
    }

    @Test
    void competingWithdrawalsCannotSpendTheSameFunds() throws Exception {
        var start = new CyclicBarrier(2);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(() -> trySpend(start, "one"));
            var second = pool.submit(() -> trySpend(start, "two"));
            assertThat(java.util.List.of(first.get(15, TimeUnit.SECONDS), second.get(15, TimeUnit.SECONDS)))
                    .containsExactlyInAnyOrder(true, false);
        }
        assertPosted(75);
    }

    private boolean trySpend(CyclicBarrier start, String key) throws Exception {
        start.await(5, TimeUnit.SECONDS);
        try {
            send(key, 75);
            return true;
        } catch (ResponseStatusException failure) {
            assertThat(failure.getStatusCode().value()).isEqualTo(422);
            return false;
        }
    }

    @Test
    void failedOutboxInsertRollsBackBothAccountsAndJournal() throws InterruptedException {
        var before = ledger.account(source, "alice");
        var other = ledger.account(destination, "bob");
        db.sql("ALTER TABLE outbox ADD CONSTRAINT reject_insert CHECK (false)").update();
        try {
            assertThatThrownBy(() -> send("recover", 20))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasStackTraceContaining("reject_insert");
        } finally {
            db.sql("ALTER TABLE outbox DROP CONSTRAINT reject_insert").update();
        }
        assertThat(ledger.account(source, "alice")).isEqualTo(before);
        assertThat(ledger.account(destination, "bob")).isEqualTo(other);
        assertThat(db.sql("SELECT id FROM transfers").query(UUID.class).list()).isEmpty();
        assertThat(db.sql("SELECT transfer_id FROM outbox").query(UUID.class).list()).isEmpty();
        send("recover", 20);
        assertPosted(20);
    }
}
