package dev.asteria.common.thread;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class NamedThreadsTest {
    @Test
    void createsDistinctNormalNonDaemonThreadsWithoutStartingThem() {
        var first = new NamedThreads("rpc");
        Thread a = first.newThread(() -> {});
        Thread b = first.newThread(() -> {});
        Thread c = new NamedThreads("rpc").newThread(() -> {});
        assertTrue(a.getName().startsWith("rpc-"));
        assertNotEquals(a.getName(), b.getName());
        assertNotEquals(a.getName(), c.getName());
        assertFalse(a.isDaemon());
        assertEquals(Thread.NORM_PRIORITY, a.getPriority());
        assertEquals(Thread.State.NEW, a.getState());
        assertThrows(IllegalArgumentException.class, () -> new NamedThreads(" "));
    }
}
