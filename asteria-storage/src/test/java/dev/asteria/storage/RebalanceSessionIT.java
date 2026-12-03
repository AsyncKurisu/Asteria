package dev.asteria.storage;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class RebalanceSessionIT {
    @Test
    void restartAndCloseWithdrawReadinessButPreserveRetirement() {
        try (FailoverTestSchema schema = new FailoverTestSchema("19")) {
            JdbcBucketStore buckets = new JdbcBucketStore(schema.source);
            try (BrokerSession session = buckets.openSession("a", "http://a")) {
                schema.jdbc.update("UPDATE ast_brokers SET rebalance_ready=TRUE,drain_requested=TRUE,drain_requested_at_ms=123 WHERE id='a'");
                buckets.heartbeat(session);
            }
            assertFalse(schema.jdbc.queryForObject("SELECT rebalance_ready FROM ast_brokers WHERE id='a'", Boolean.class));
            schema.jdbc.update("UPDATE ast_brokers SET rebalance_ready=TRUE WHERE id='a'");
            try (BrokerSession session = buckets.openSession("a", "http://a-new")) {
                assertFalse(schema.jdbc.queryForObject("SELECT rebalance_ready FROM ast_brokers WHERE id='a'", Boolean.class));
                assertTrue(schema.jdbc.queryForObject("SELECT drain_requested FROM ast_brokers WHERE id='a'", Boolean.class));
                assertEquals(123L, schema.jdbc.queryForObject("SELECT drain_requested_at_ms FROM ast_brokers WHERE id='a'", Long.class));
                buckets.heartbeat(session);
                assertFalse(schema.jdbc.queryForObject("SELECT rebalance_ready FROM ast_brokers WHERE id='a'", Boolean.class));
            }
        }
    }
}
