package dev.asteria.test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

/** Process-listener ports outside the usual Windows/Linux outgoing ephemeral ranges. */
final class ProcessPorts {
    private static final int FIRST = 20000;
    private static final int COUNT = 10000;
    private static final Set<Integer> ASSIGNED = new HashSet<>();
    private static int next = ThreadLocalRandom.current().nextInt(COUNT);

    private ProcessPorts() {
    }

    /** Probes availability and avoids assigning the same port twice within the test JVM. */
    static synchronized int allocate() throws IOException {
        for (int index = 0; index < COUNT; index++) {
            int candidate = FIRST + next;
            next = (next + 1) % COUNT;
            if (ASSIGNED.contains(candidate)) {
                continue;
            }
            try (ServerSocket socket = new ServerSocket()) {
                socket.setReuseAddress(false);
                socket.bind(new InetSocketAddress(candidate));
                ASSIGNED.add(candidate);
                return candidate;
            } catch (IOException occupied) {
                // An unrelated listener may already use this port; never stop it.
            }
        }
        throw new IOException("No available process test port in 20000..29999");
    }
}
