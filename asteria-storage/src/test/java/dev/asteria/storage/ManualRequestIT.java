package dev.asteria.storage;

import org.junit.jupiter.api.Test;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ManualRequestIT {
    @Test
    void upgradeAndRollbackKeepHistoryAndAllowOnlyOneCommitPerBinaryKey() throws Exception {
        try (var db = new FailoverTestSchema("22");
             var broker = new TestBrokerResources(db.source, "a", List.of("a"))) {
            var store = new JdbcTaskStore(db.source, broker.getSession(), broker.getAuthorization(),
                    Duration.ofSeconds(30));
            Instant now = Instant.now();
            String id = store.createTrigger("manual", now);
            store.saveDraft(id, "{\"timeoutMillis\":0}", now);
            store.publish(id, ignored -> { }, now);
            store.setEnabled(id, true, now);
            String historical = store.createRun(id, now).getId();
            db.migrate("23");
            assertEquals(historical, store.getRun(historical).getId());
            var tx = new TransactionTemplate(new DataSourceTransactionManager(db.source));
            tx.executeWithoutResult(status -> {
                store.createRun(id, now, null, "Attempt.1");
                assertNotNull(store.acceptedRun("Attempt.1"));
                status.setRollbackOnly();
            });
            assertNull(store.acceptedRun("Attempt.1"));
            var run = store.createRun(id, now, null, "Attempt.1");
            assertThrows(DuplicateKeyException.class, () -> store.createRun(id, now, null, "Attempt.1"));
            assertEquals(run.getId(), store.acceptedRun("Attempt.1").getId());
            assertNull(store.acceptedRun("attempt.1"));
            for (String table : List.of("ast_runs", "ast_jobs", "ast_tasks")) {
                assertEquals(2, db.jdbc.queryForObject("SELECT COUNT(*) FROM " + table, Integer.class));
            }
            for (String invalid : List.of("", "a b", "a,b", "a".repeat(129))) {
                assertThrows(IllegalArgumentException.class, () -> store.acceptedRun(invalid));
            }
        }
    }
}
