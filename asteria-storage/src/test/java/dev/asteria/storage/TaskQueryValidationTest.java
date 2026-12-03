package dev.asteria.storage;

import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.junit.jupiter.api.Assertions.assertThrows;

class TaskQueryValidationTest {
    private final JdbcTaskQueryStore queries = new JdbcTaskQueryStore(new DriverManagerDataSource());

    @Test
    void invalidPaginationAndFiltersFailBeforeOpeningDatabaseConnection() {
        assertThrows(IllegalArgumentException.class, () -> queries.dead(null, null, null, null, null, 0));
        assertThrows(IllegalArgumentException.class, () -> queries.dead(null, null, null, null, null, 201));
        assertThrows(IllegalArgumentException.class, () -> queries.dead(null, Instant.ofEpochMilli(2),
                Instant.ofEpochMilli(1), null, null, 50));
        assertThrows(IllegalArgumentException.class, () -> queries.dead(null, null, null, null, "not-a-cursor", 50));
        assertThrows(IllegalArgumentException.class, () -> queries.dead(null, Instant.MAX, null, null, null, 50));
        assertThrows(IllegalArgumentException.class, () -> queries.attempts("task", -1, 50));
        assertThrows(IllegalArgumentException.class, () -> queries.attempts("task", 0, 201));
    }
}
