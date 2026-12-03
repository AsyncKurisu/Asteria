package dev.asteria.storage;

import java.util.List;

/** Keyset-paginated DEAD Tasks; a null cursor means there is no further page. */
public final class DeadTaskPage {
    private final List<TaskDetails> items;
    private final String nextCursor;

    public DeadTaskPage(List<TaskDetails> items, String nextCursor) {
        this.items = List.copyOf(items);
        this.nextCursor = nextCursor;
    }

    public List<TaskDetails> getItems() {
        return items;
    }

    public String getNextCursor() {
        return nextCursor;
    }
}
