package dev.asteria.broker.worker;

import java.util.HashMap;
import java.util.Map;

/**
 * Routing advice local to one registration. A newer base heartbeat replaces sent
 * estimates, but cannot account for dispatches still being prepared. Never grants capacity.
 */
public final class AdaptiveLoad {
    private static final int MAX_TRACKED = 4096;
    private final Map<String, String> sent = new HashMap<>();
    private int preparing;

    public synchronized int outstanding() {
        return preparing + sent.size();
    }

    /** Count preparing and sent attempts once, including non-adaptive routes in prefetch mode. */
    public synchronized int remaining(long headroom) {
        return (int) Math.max(0, Math.min(MAX_TRACKED, headroom) - outstanding());
    }

    public synchronized void begin() {
        preparing++;
    }

    public synchronized void abort() {
        preparing--;
    }

    public synchronized void sending(String taskId, String token) {
        preparing--;
        if (sent.size() < MAX_TRACKED || sent.containsKey(taskId)) {
            sent.put(taskId, token);
        }
    }

    public synchronized void finish(String taskId, String token) {
        sent.remove(taskId, token);
    }

    synchronized void heartbeat() {
        sent.clear();
    }
}
