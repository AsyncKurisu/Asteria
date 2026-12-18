package dev.asteria.broker.worker;

import org.junit.jupiter.api.Test;

import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class AdaptiveLoadTest {
    @Test
    void heartbeatReplacesSentEstimatesButCannotClearPreparations() {
        AdaptiveLoad load = new AdaptiveLoad();
        load.begin();
        load.sending("t1", "1");
        load.begin();
        load.begin();
        assertEquals(3, load.outstanding());
        load.heartbeat();
        assertEquals(2, load.outstanding());
        load.abort();
        load.sending("t2", "1");
        load.finish("t1", "1");
        assertEquals(1, load.outstanding());
        load.finish("t2", "1");
        load.finish("t2", "1");
        assertEquals(0, load.outstanding());
    }

    @Test
    void fencingTokensAreScopedToTaskAndOldCallbacksCannotClearRetries() {
        AdaptiveLoad load = new AdaptiveLoad();
        for (String task : new String[]{"a", "b"}) {
            load.begin();
            load.sending(task, "1");
        }
        load.begin();
        load.sending("a", "2");
        load.finish("a", "1");
        assertEquals(2, load.outstanding());
        load.finish("a", "2");
        assertEquals(1, load.outstanding());
        load.finish("b", "1");
        assertEquals(0, load.outstanding());
    }

    @Test
    void missingCallbacksHaveBoundedMemoryUntilNextHeartbeat() {
        AdaptiveLoad load = new AdaptiveLoad();
        for (int i = 0; i < 5000; i++) {
            load.begin();
            load.sending("t" + i, "1");
        }
        assertEquals(4096, load.outstanding());
        load.heartbeat();
        assertEquals(0, load.outstanding());
    }

    @Test
    void concurrentDispatchAndHeartbeatsLeaveNoGhostLoad() throws Exception {
        AdaptiveLoad load = new AdaptiveLoad();
        var pool = Executors.newFixedThreadPool(4);
        try {
            var jobs = new java.util.ArrayList<java.util.concurrent.Future<?>>();
            for (int thread = 0; thread < 4; thread++) {
                String prefix = thread + "-";
                jobs.add(pool.submit(() -> {
                    for (int i = 0; i < 1000; i++) {
                        load.begin();
                        if (i % 5 == 0) {
                            load.heartbeat();
                            load.abort();
                        } else {
                            String task = prefix + i;
                            load.sending(task, "1");
                            load.finish(task, "1");
                        }
                        assertTrue(load.outstanding() >= 0);
                    }
                }));
            }
            for (var job : jobs) {
                job.get(10, TimeUnit.SECONDS);
            }
            assertEquals(0, load.outstanding());
        } finally {
            pool.shutdownNow();
        }
    }
}
