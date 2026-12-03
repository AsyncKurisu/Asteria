package dev.asteria.test;

import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertTrue;

class ProcessPortsTest {
    @Test
    void processListenersGetDistinctAvailablePortsBelowEphemeralRange() throws Exception {
        Set<Integer> ports = new HashSet<>();
        for (int index = 0; index < 16; index++) {
            int port = ProcessPorts.allocate();
            assertTrue(port >= 20000 && port < 30000);
            assertTrue(ports.add(port));
            try (ServerSocket listener = new ServerSocket()) {
                listener.setReuseAddress(false);
                listener.bind(new InetSocketAddress(port));
            }
        }
    }
}
