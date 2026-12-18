package dev.asteria.storage;

import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** A nested repository call may join an outer transaction. Observe only its final commit. */
final class CommittedObservation implements TransactionSynchronization {
    private final Runnable action;

    private CommittedObservation(Runnable action) {
        this.action = action;
    }

    static void register(Runnable action) {
        TransactionSynchronizationManager.registerSynchronization(new CommittedObservation(action));
    }

    @Override
    public void afterCommit() {
        try {
            action.run();
        } catch (RuntimeException failure) {
            // An observer cannot convert an already committed result into a failed RPC.
            System.getLogger(CommittedObservation.class.getName()).log(System.Logger.Level.WARNING,
                    "Post-commit observation failed", failure);
        }
    }
}
