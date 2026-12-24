package dev.ledger;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.HashSet;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers
@SpringBootTest
@AutoConfigureMockMvc
class LedgerDemoTest {
    @Container static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final KafkaContainer kafka = new KafkaContainer("apache/kafka:3.9.1");
    private static final String alice = UUID.randomUUID().toString();
    private static final String bob = UUID.randomUUID().toString();

    @DynamicPropertySource
    static void configure(DynamicPropertyRegistry properties) {
        properties.add("spring.datasource.url", postgres::getJdbcUrl);
        properties.add("spring.datasource.username", postgres::getUsername);
        properties.add("spring.datasource.password", postgres::getPassword);
        properties.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        properties.add("spring.flyway.locations", () -> "classpath:db/migration");
        properties.add("ALICE_TOKEN", () -> alice);
        properties.add("BOB_TOKEN", () -> bob);
    }

    @Autowired MockMvc api;
    @Autowired JdbcClient db;
    @Autowired ObjectMapper json;

    private UUID account(String token) throws Exception {
        var result = api.perform(post("/api/accounts").header("Authorization", "Bearer " + token))
                .andExpect(status().isCreated()).andReturn();
        return json.readValue(result.getResponse().getContentAsString(), Ledger.Account.class).id();
    }

    private UUID submit(int key, String body) throws Exception {
        var result = api.perform(post("/api/transfers").header("Authorization", "Bearer " + alice)
                        .header("Idempotency-Key", "demo-" + key).contentType("application/json").content(body))
                .andExpect(status().isOk()).andReturn();
        return json.readValue(result.getResponse().getContentAsString(), Api.Result.class).id();
    }

    @Test
    void replay() throws Exception {
        UUID from = account(alice);
        UUID to = account(bob);
        db.sql("UPDATE accounts SET opening_balance=1000, balance=1000 WHERE id=?").param(from).update();
        api.perform(get("/api/accounts/{id}", from)).andExpect(status().isUnauthorized());
        api.perform(get("/api/accounts/{id}", from).header("Authorization", "Bearer " + bob))
                .andExpect(status().isForbidden());

        String body = json.writeValueAsString(new Ledger.Transfer(from, to, 1));
        var ids = new HashSet<UUID>();
        int duplicates = 0;
        for (int key = 1; key <= 450; key++) {
            UUID id = submit(key, body);
            ids.add(id);
            if (key % 9 == 0) {
                assertThat(submit(key, body)).isEqualTo(id);
                duplicates++;
            }
        }
        assertThat(duplicates).isEqualTo(50);
        assertThat(ids).hasSize(450);
        assertThat(db.sql("SELECT id FROM transfers").query(UUID.class).list())
                .containsExactlyInAnyOrderElementsOf(ids);
        assertThat(db.sql("SELECT balance FROM accounts ORDER BY owner").query(Long.class).list())
                .containsExactly(550L, 450L);
        var page = api.perform(get("/api/accounts/{id}/transactions", from)
                        .header("Authorization", "Bearer " + alice).param("limit", "1"))
                .andExpect(status().isOk()).andReturn();
        var entries = json.readValue(page.getResponse().getContentAsString(), Ledger.Entry[].class);
        assertThat(entries).hasSize(1);
        assertThat(entries[0].delta()).isEqualTo(-1);
        assertThat(ids).contains(entries[0].transferId());
        long drift = db.sql("""
                SELECT sum(abs(balance - opening_balance - coalesce(delta, 0)))
                FROM accounts LEFT JOIN (SELECT account_id, sum(delta) delta FROM entries GROUP BY account_id) e
                ON accounts.id = e.account_id
                """).query(Long.class).single();
        assertThat(drift).isZero();

        long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
        int processed;
        do {
            processed = db.sql("""
                    SELECT count(*) FROM outbox JOIN receipts USING (transfer_id)
                    WHERE published_at IS NOT NULL
                    """).query(Integer.class).single();
            if (processed == ids.size()) break;
            Thread.sleep(200);
        } while (System.nanoTime() < deadline);
        assertThat(processed).isEqualTo(ids.size());
        System.out.printf("requests=%d duplicates=%d transfers=%d receipts=%d drift=%d%n",
                ids.size() + duplicates, duplicates, ids.size(), processed, drift);
    }
}
