package dev.ledger;

import io.micrometer.core.instrument.MeterRegistry;
import jakarta.validation.constraints.*;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;
import static org.springframework.http.HttpStatus.*;

@Service
class Ledger {
    record Account(UUID id, String owner, long balance, long version) {}
    record Transfer(@NotNull UUID source, @NotNull UUID destination, @Positive long amount) {}
    record Receipt(UUID id, String requestHash) {}
    record Entry(UUID transferId, UUID counterparty, long delta, Instant createdAt) {}

    private final JdbcClient db;
    private final TransactionTemplate tx;
    private final MeterRegistry meters;

    Ledger(JdbcClient db, TransactionTemplate tx, MeterRegistry meters) {
        this.db = db;
        this.tx = tx;
        this.meters = meters;
    }

    Account create(String owner) {
        return db.sql("INSERT INTO accounts(id, owner) VALUES (?,?) RETURNING id,owner,balance,version")
            .params(UUID.randomUUID(), owner).query(Account.class).single();
    }

    Account account(UUID id, String owner) {
        Account a = db.sql("SELECT id,owner,balance,version FROM accounts WHERE id=?")
            .param(id).query(Account.class).optional()
            .orElseThrow(() -> new ResponseStatusException(NOT_FOUND, "Unknown account"));
        if (owner != null && !a.owner.equals(owner)) {
            throw new ResponseStatusException(FORBIDDEN, "Account belongs to another user");
        }
        return a;
    }

    List<Entry> history(UUID id, String owner, int limit, int offset) {
        account(id, owner);
        return db.sql("""
            SELECT transfer_id,counterparty,delta,created_at FROM entries
            WHERE account_id=? ORDER BY created_at DESC,transfer_id DESC LIMIT ? OFFSET ?
            """).params(id, limit, offset).query(Entry.class).list();
    }

    UUID transfer(String actor, String key, Transfer request) throws InterruptedException {
        if (request.source.equals(request.destination)) {
            throw new ResponseStatusException(BAD_REQUEST, "Accounts must differ");
        }
        String hash = hash(request);
        for (int attempt = 0; attempt < 4; attempt++) {
            boolean lockRows = attempt == 3;
            try {
                return tx.execute(status -> post(actor, key, hash, request, lockRows));
            } catch (OptimisticLockingFailureException conflict) {
                meters.counter("ledger.conflicts").increment();
                Thread.sleep(ThreadLocalRandom.current().nextLong(1, 5L << attempt));
            }
        }
        throw new ResponseStatusException(SERVICE_UNAVAILABLE, "Contention, retry with the same key");
    }

    private UUID post(String actor, String key, String hash, Transfer t, boolean lockRows) {
        // Serialize only requests sharing a key. A hash collision just queues unrelated work.
        db.sql("SELECT pg_advisory_xact_lock(hashtextextended(?,0))")
            .param(actor + "/" + key).query().singleRow();
        var previous = db.sql("SELECT id,request_hash FROM transfers WHERE actor=? AND request_key=?")
            .params(actor, key).query(Receipt.class).optional();
        if (previous.isPresent()) {
            if (!previous.get().requestHash.equals(hash)) {
                throw new ResponseStatusException(CONFLICT, "Key already used for another transfer");
            }
            return previous.get().id;
        }
        // On repeated contention, queue behind writers in the same UUID order as apply().
        if (lockRows) {
            for (UUID id : new TreeSet<>(List.of(t.source, t.destination))) {
                db.sql("SELECT id FROM accounts WHERE id=? FOR NO KEY UPDATE")
                    .param(id).query(UUID.class).optional();
            }
        }
        Account from = account(t.source, actor);
        Account to = account(t.destination, null);
        if (from.balance < t.amount) {
            throw new ResponseStatusException(UNPROCESSABLE_ENTITY, "Insufficient funds");
        }
        if (Long.MAX_VALUE - to.balance < t.amount) {
            throw new ResponseStatusException(UNPROCESSABLE_ENTITY, "Balance limit exceeded");
        }
        // Use the same lock order for both directions.
        if (from.id.compareTo(to.id) < 0) {
            apply(from, -t.amount);
            apply(to, t.amount);
        } else {
            apply(to, t.amount);
            apply(from, -t.amount);
        }
        UUID id = UUID.randomUUID();
        db.sql("""
            INSERT INTO transfers(id,actor,request_key,request_hash,source,destination,amount)
            VALUES (?,?,?,?,?,?,?)
            """).params(id, actor, key, hash, from.id, to.id, t.amount).update();
        db.sql("INSERT INTO outbox(transfer_id) VALUES (?)").param(id).update();
        return id;
    }

    private void apply(Account a, long delta) {
        int changed = db.sql("""
            UPDATE accounts SET balance=balance+?, version=version+1 WHERE id=? AND version=?
            """).params(delta, a.id, a.version).update();
        if (changed == 0) throw new OptimisticLockingFailureException("Stale account");
    }

    private static String hash(Transfer t) {
        String canonical = t.source + "/" + t.destination + "/" + t.amount;
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                .digest(canonical.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
