package dev.asteria.test;

import java.util.List;

/** Test-fixture cleanup that never abandons later processes or the schema after an assertion failure. */
final class AcceptanceCleanup {
    private AcceptanceCleanup() {
    }

    static void closeAll(List<? extends AutoCloseable> resources) throws Exception {
        Throwable first = null;
        for (AutoCloseable resource : resources) {
            try {
                resource.close();
            } catch (Exception | AssertionError failure) {
                if (first == null) {
                    first = failure;
                } else {
                    first.addSuppressed(failure);
                }
            }
        }
        if (first instanceof Exception failure) {
            throw failure;
        }
        if (first instanceof AssertionError failure) {
            throw failure;
        }
    }
}
