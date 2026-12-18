package dev.asteria.test;

import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.util.LinkedHashMap;
import java.util.Map;

/** Samples process-local JVM counters through the existing test-only control sockets. */
final class JvmTestTelemetry {
    private JvmTestTelemetry() {
    }

    static Map<String, Object> sample() {
        var heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
        var collectors = ManagementFactory.getGarbageCollectorMXBeans();
        var values = new LinkedHashMap<String, Object>();
        values.put("heapUsedBytes", heap.getUsed());
        values.put("heapMaxBytes", heap.getMax());
        values.put("gcCollectionCount", collectors.stream()
                .mapToLong(GarbageCollectorMXBean::getCollectionCount).filter(value -> value >= 0).sum());
        values.put("gcCollectionMillis", collectors.stream()
                .mapToLong(GarbageCollectorMXBean::getCollectionTime).filter(value -> value >= 0).sum());
        values.put("gcCollectors", collectors.stream().map(GarbageCollectorMXBean::getName).sorted().toList());
        if (Boolean.getBoolean("asteria.test.observation")) {
            values.put("threads", ManagementFactory.getThreadMXBean().getThreadCount());
            if (ManagementFactory.getOperatingSystemMXBean() instanceof com.sun.management.OperatingSystemMXBean os) {
                values.put("cpuNanos", os.getProcessCpuTime());
            }
        }
        return values;
    }
}
