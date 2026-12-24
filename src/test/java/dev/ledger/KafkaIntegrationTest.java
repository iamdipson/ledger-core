package dev.ledger;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.*;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.*;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class KafkaIntegrationTest {
    private static final String TOPIC = "ledger.transfers";
    private static final String DLT = TOPIC + ".DLT";
    @Container static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final KafkaContainer broker = new KafkaContainer("apache/kafka:3.9.1");

    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final LinkedBlockingQueue<String> delivered = new LinkedBlockingQueue<>();
    private JdbcClient db;
    private TransactionTemplate tx;
    private DefaultKafkaProducerFactory<String, String> producers;
    private KafkaTemplate<String, String> kafka;
    private KafkaMessageListenerContainer<String, String> listener;
    private Map<String, Object> consumerConfig;
    private String id;

    @BeforeAll
    void start() throws Exception {
        var ds = new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        new ResourceDatabasePopulator(new ClassPathResource("db/migration/V1__ledger.sql")).execute(ds);
        db = JdbcClient.create(ds);
        tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
        String servers = broker.getBootstrapServers();
        try (var admin = Admin.create(Map.of("bootstrap.servers", servers))) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1), new NewTopic(DLT, 1, (short) 1)))
                    .all().get(30, TimeUnit.SECONDS);
        }
        producers = new DefaultKafkaProducerFactory<>(Map.of("bootstrap.servers", servers),
                new StringSerializer(), new StringSerializer());
        kafka = new KafkaTemplate<>(producers);
        consumerConfig = Map.of("bootstrap.servers", servers, "group.id", "ledger-audit",
                "auto.offset.reset", "earliest", "enable.auto.commit", false);
        var consumers = new DefaultKafkaConsumerFactory<>(consumerConfig, new StringDeserializer(), new StringDeserializer());
        var audit = new TransferAudit(db);
        var props = new ContainerProperties(TOPIC);
        props.setAckMode(ContainerProperties.AckMode.RECORD);
        props.setMessageListener((MessageListener<String, String>) record -> {
            audit.receive(record);
            delivered.add(record.value());
        });
        listener = new KafkaMessageListenerContainer<>(consumers, props);
        listener.setCommonErrorHandler(TransferAudit.auditErrorHandler(kafka));
        listener.start();
    }

    @AfterAll
    void stop() {
        if (listener != null) listener.stop();
        if (producers != null) producers.destroy();
        meters.close();
    }

    @BeforeEach
    void transfer() throws InterruptedException {
        db.sql("TRUNCATE accounts CASCADE").update();
        var ledger = new Ledger(db, tx, meters);
        UUID from = ledger.create("alice").id();
        UUID to = ledger.create("bob").id();
        db.sql("UPDATE accounts SET opening_balance=100, balance=100 WHERE id=?").param(from).update();
        id = ledger.transfer("alice", "test", new Ledger.Transfer(from, to, 25)).toString();
    }

    @Test
    void republishesPendingTransferAfterBrokerIsReachable() throws Exception {
        // Simulate an unreachable broker without stopping the shared consumer.
        var offline = new DefaultKafkaProducerFactory<String, String>(
                Map.of("bootstrap.servers", "127.0.0.1:1", "max.block.ms", 500),
                new StringSerializer(), new StringSerializer());
        var publisher = new OutboxPublisher(db, tx, new KafkaTemplate<>(offline), meters);
        var before = db.sql("SELECT next_attempt FROM outbox").query(java.sql.Timestamp.class).single();
        try {
            publisher.publish();
            assertThat(db.sql("SELECT next_attempt FROM outbox WHERE published_at IS NULL AND attempts = 1")
                    .query(java.sql.Timestamp.class).single()).isAfter(before);
            offline.updateConfigs(Map.of("bootstrap.servers", broker.getBootstrapServers(), "max.block.ms", 10000));
            offline.reset();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (System.nanoTime() < deadline) {
                publisher.publish();
                if (db.sql("SELECT published_at IS NOT NULL FROM outbox").query(Boolean.class).single()) break;
                Thread.sleep(100);
            }
        } finally {
            offline.destroy();
        }
        assertThat(delivered.poll(30, TimeUnit.SECONDS)).isEqualTo(id);
        assertThat(db.sql("SELECT transfer_id FROM outbox WHERE published_at IS NOT NULL")
                .query(UUID.class).single()).isEqualTo(UUID.fromString(id));
    }

    @Test
    void twoDeliveriesCreateOneReceiptWithoutMovingMoneyAgain() throws Exception {
        for (int i = 0; i < 2; i++) kafka.send(TOPIC, id, id).get(10, TimeUnit.SECONDS);
        for (int i = 0; i < 2; i++) assertThat(delivered.poll(30, TimeUnit.SECONDS)).isEqualTo(id);
        assertThat(db.sql("SELECT transfer_id FROM receipts").query(UUID.class).list())
                .containsExactly(UUID.fromString(id));
        assertThat(db.sql("SELECT balance FROM accounts ORDER BY owner").query(Long.class).list())
                .containsExactly(75L, 25L);
    }

    @Test
    void malformedEventGoesToDeadLetterTopicAndNextEventSucceeds() throws Exception {
        try (var reader = new KafkaConsumer<>(consumerConfig, new StringDeserializer(), new StringDeserializer())) {
            var partition = new TopicPartition(DLT, 0);
            reader.assign(List.of(partition));
            reader.seek(partition, 0);
            kafka.send(TOPIC, id, "invalid").get(10, TimeUnit.SECONDS);
            kafka.send(TOPIC, id, id).get(10, TimeUnit.SECONDS);
            assertThat(delivered.poll(30, TimeUnit.SECONDS)).isEqualTo(id);
            var failed = reader.poll(Duration.ofSeconds(15)).records(partition);
            assertThat(failed).hasSize(1);
            assertThat(failed.getFirst().key()).isEqualTo(id);
            assertThat(failed.getFirst().value()).isEqualTo("invalid");
        }
    }
}
