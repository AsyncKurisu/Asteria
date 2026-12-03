package dev.asteria.remote;

import dev.asteria.common.thread.NamedThreads;
import java.util.concurrent.*;

/** Endpoint-owned executors, shared by that endpoint's connections. */
final class RpcResources implements AutoCloseable {
    final ThreadPoolExecutor business = new ThreadPoolExecutor(4, 4, 0, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(1024), new NamedThreads("rpc-business"), new ThreadPoolExecutor.AbortPolicy());
    final ScheduledThreadPoolExecutor deadlines = new ScheduledThreadPoolExecutor(1, new NamedThreads("rpc-deadline"));
    final ScheduledThreadPoolExecutor completions = new ScheduledThreadPoolExecutor(2, new NamedThreads("rpc-completion"));

    RpcResources() {
        deadlines.setRemoveOnCancelPolicy(true);
        deadlines.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        completions.setRemoveOnCancelPolicy(true);
    }

    @Override
    public void close() {
        business.shutdownNow();
        deadlines.shutdownNow();
        await(business);
        await(deadlines);
        completions.shutdown();
        // A user callback may itself close the endpoint; never wait on its own pool.
        if (!Thread.currentThread().getName().startsWith("rpc-completion-")) {
            await(completions);
        }
    }

    private static void await(ExecutorService executor) {
        if (Thread.currentThread().getName().startsWith("rpc-business-")) {
            return;
        }
        try {
            executor.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }
}
