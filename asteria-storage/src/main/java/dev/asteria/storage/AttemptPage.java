package dev.asteria.storage;

import java.util.List;

/** Physical Attempt history, ordered by increasing attempt number. */
public final class AttemptPage {
    private final List<TaskAttempt> items;
    private final Integer nextAttemptNo;

    public AttemptPage(List<TaskAttempt> items, Integer nextAttemptNo) {
        this.items = List.copyOf(items);
        this.nextAttemptNo = nextAttemptNo;
    }

    public List<TaskAttempt> getItems() {
        return items;
    }

    public Integer getNextAttemptNo() {
        return nextAttemptNo;
    }
}
