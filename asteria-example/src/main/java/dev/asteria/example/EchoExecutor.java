package dev.asteria.example;

import dev.asteria.common.json.Json;
import dev.asteria.worker.TaskContext;
import dev.asteria.worker.TaskExecutor;
import dev.asteria.worker.spring.AsteriaExecutor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;

/** Returns the input and the identity of the actual Worker process. */
@Component
@AsteriaExecutor("echo")
public final class EchoExecutor implements TaskExecutor {
    private final String workerId;

    public EchoExecutor(@Value("${asteria.worker.worker-id}") String workerId) {
        this.workerId = workerId;
    }

    @Override
    public void execute(TaskContext context) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("workerId", workerId);
        result.put("pid", ProcessHandle.current().pid());
        result.put("input", context.getParameters());
        result.put("executionId", context.getExecutionId());
        result.put("attemptNo", context.getAttemptNo());
        result.put("taskId", context.getTaskId());
        result.put("jobId", context.getJobId());
        result.put("runId", context.getRunId());
        context.setResult(Json.tree(result));
    }
}
