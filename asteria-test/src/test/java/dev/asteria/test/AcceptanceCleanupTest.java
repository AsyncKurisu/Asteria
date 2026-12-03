package dev.asteria.test;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class AcceptanceCleanupTest {
    @Test
    void assertionFailureDoesNotAbandonOtherProcessesOrSchema() {
        List<String> closed = new ArrayList<>();
        AssertionError first = new AssertionError("child did not exit");
        IOException second = new IOException("another child could not close");
        AssertionError actual = assertThrows(AssertionError.class, () -> AcceptanceCleanup.closeAll(List.of(
                () -> { throw first; },
                () -> { closed.add("second process"); throw second; },
                () -> closed.add("drop isolated schema"))));
        assertSame(first, actual);
        assertEquals(List.of("second process", "drop isolated schema"), closed);
        assertSame(second, actual.getSuppressed()[0]);
    }

    @Test
    void startupFailureStillDropsSchemaWhenNoProcessWasCreated() throws Exception {
        List<String> actions = new ArrayList<>();
        AcceptanceCleanup.closeAll(List.of(() -> actions.add("drop isolated schema")));
        assertEquals(List.of("drop isolated schema"), actions);
    }
}
