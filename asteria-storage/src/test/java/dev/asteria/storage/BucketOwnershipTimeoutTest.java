package dev.asteria.storage;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

class BucketOwnershipTimeoutTest {
    @Test
    void renewalIntervalMustSupportJdbcWholeSecondTimeout() {
        DriverManagerDataSource source = new DriverManagerDataSource();
        assertThrows(IllegalArgumentException.class,
                () -> new JdbcBucketOwnershipRepository(source, Duration.ofSeconds(3), Duration.ofMillis(999)));
        assertDoesNotThrow(() -> new JdbcBucketOwnershipRepository(source, Duration.ofSeconds(3), Duration.ofSeconds(1)));
    }
}
