package dev.asteria.storage;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import static org.junit.jupiter.api.Assertions.*;

class BucketOwnershipConfigurationTest {
    @Test
    void validatesDataSourceAndLeaseDuration() {
        DriverManagerDataSource source = new DriverManagerDataSource();
        assertThrows(NullPointerException.class, () -> new JdbcBucketOwnershipRepository(null));
        assertThrows(NullPointerException.class, () -> new JdbcBucketOwnershipRepository(source, null));
        assertThrows(IllegalArgumentException.class, () -> new JdbcBucketOwnershipRepository(source, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> new JdbcBucketOwnershipRepository(source, Duration.ofMillis(-1)));
        assertThrows(IllegalArgumentException.class, () -> new JdbcBucketOwnershipRepository(source, Duration.ofNanos(1)));
        assertThrows(IllegalArgumentException.class, () -> new JdbcBucketOwnershipRepository(source, Duration.ofSeconds(Long.MAX_VALUE)));
        assertDoesNotThrow(() -> new JdbcBucketOwnershipRepository(source, Duration.ofMillis(1)));
    }
}
