package dev.asteria.broker.task;

import dev.asteria.broker.cluster.BucketActivity;
import dev.asteria.storage.JdbcTaskStore;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import java.time.Duration;
import static org.junit.jupiter.api.Assertions.*;

class RecoveryScannerTest {
    @Test
    void permissionPreventsDatabaseAccessAndClosePreventsRestart() {
        JdbcTaskStore store = new JdbcTaskStore(new DriverManagerDataSource("jdbc:missing:never"), "broker");
        try (RecoveryScanner scanner = new RecoveryScanner(store, new BucketActivity(), Duration.ofMillis(1), 2)) {
            scanner.permitWhile(() -> false);
            assertEquals(0, scanner.runOnce());
            scanner.start();
            scanner.close();
            assertEquals(0, scanner.runOnce());
            assertThrows(IllegalStateException.class, scanner::start);
        }
    }

    @Test
    void rejectsInvalidSchedulingBeforeStartingThreads() {
        JdbcTaskStore store = new JdbcTaskStore(new DriverManagerDataSource("jdbc:missing:never"), "broker");
        for (Duration invalid : new Duration[]{Duration.ZERO, Duration.ofNanos(1), Duration.ofSeconds(Long.MAX_VALUE)}) {
            assertThrows(IllegalArgumentException.class,
                    () -> new RecoveryScanner(store, new BucketActivity(), invalid, 1));
        }
        assertThrows(IllegalArgumentException.class,
                () -> new RecoveryScanner(store, new BucketActivity(), Duration.ofMillis(1), 0));
    }
}
