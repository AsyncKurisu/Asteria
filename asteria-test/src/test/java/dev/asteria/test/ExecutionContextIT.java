package dev.asteria.test;

import com.fasterxml.jackson.databind.JsonNode;
import dev.asteria.broker.task.TaskService;
import dev.asteria.broker.trigger.ExecutorConfiguration;
import dev.asteria.broker.trigger.ScheduleService;
import dev.asteria.broker.trigger.TriggerService;
import dev.asteria.broker.worker.WorkerRegistry;
import dev.asteria.broker.workflow.WorkflowConfiguration;
import dev.asteria.broker.workflow.WorkflowService;
import dev.asteria.common.json.Json;
import dev.asteria.remote.RpcServer;
import dev.asteria.storage.AttemptStatus;
import dev.asteria.storage.JdbcBucketStore;
import dev.asteria.storage.JdbcRegistrationStore;
import dev.asteria.storage.JdbcTaskStore;
import dev.asteria.storage.JobData;
import dev.asteria.storage.RunData;
import dev.asteria.storage.TaskAttempt;
import dev.asteria.storage.TaskAttemptRepository;
import dev.asteria.storage.TaskData;
import dev.asteria.storage.TaskEvent;
import dev.asteria.storage.TransitionDisposition;
import dev.asteria.worker.ExecutorRegistry;
import dev.asteria.worker.TaskContext;
import dev.asteria.worker.TaskExecutor;
import dev.asteria.worker.WorkerContext;
import dev.asteria.worker.WorkerRuntime;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

import java.net.InetSocketAddress;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

class ExecutionContextIT {
    @Test
    void manualRecoveryDoesNotRepeatFixedDelayCompletionFeedback() throws Exception {
        try (Fixture fixture = new Fixture();
             WorkerRuntime worker = fixture.worker(context -> {
                 if (context.getAttemptNo() == 1) {
                     throw new IllegalStateException("scheduled task needs manual recovery");
                 }
             });
             ScheduleService schedules = new ScheduleService(fixture.store, fixture.tasks, Clock.systemUTC())) {
            worker.start();
            await(() -> worker.registeredBrokerCount() == 1);
            String trigger = fixture.trigger(Json.read(Json.write(Map.of(
                    "applicationName", fixture.app, "executorName", "execute",
                    "schedule", Map.of("type", "FIXED_DELAY", "intervalMillis", 120000))), ExecutorConfiguration.class));
            assertEquals(1, schedules.scanOnce());
            JdbcTemplate jdbc = new JdbcTemplate(fixture.businessSource);
            String runId = jdbc.queryForObject("SELECT id FROM ast_runs WHERE trigger_id=?", String.class, trigger);
            TaskData dead = fixture.awaitDead(runId);
            Long next = jdbc.queryForObject("SELECT next_fire_time_ms FROM ast_schedules WHERE trigger_id=?", Long.class, trigger);
            Integer occurrences = jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences o JOIN ast_schedules s "
                    + "ON s.id=o.schedule_id WHERE s.trigger_id=?", Integer.class, trigger);
            assertEquals(2, occurrences);
            assertEquals(Boolean.TRUE, jdbc.queryForObject("SELECT schedule_feedback_consumed FROM ast_runs WHERE id=?",
                    Boolean.class, runId));

            assertTrue(fixture.apply(TaskEvent.manualRetry(dead, dead.getVersion(), Instant.now(),
                    "restore scheduled task without changing schedule", null)).isApplied());
            fixture.tasks.dispatch(fixture.store.runForTask(dead.getId()));
            fixture.awaitSuccess(runId);
            assertEquals(next, jdbc.queryForObject("SELECT next_fire_time_ms FROM ast_schedules WHERE trigger_id=?",
                    Long.class, trigger));
            assertEquals(occurrences, jdbc.queryForObject("SELECT COUNT(*) FROM ast_occurrences o JOIN ast_schedules s "
                    + "ON s.id=o.schedule_id WHERE s.trigger_id=?", Integer.class, trigger));
        }
    }

    @Test
    void manualRecoveryOfUnassignedDeadTaskCreatesItsFirstPhysicalAttempt() throws Exception {
        try (Fixture fixture = new Fixture()) {
            RunData run = fixture.triggers.fire(fixture.trigger(fixture.configuration("SINGLE", 0, "{}")));
            TaskData dead = fixture.awaitDead(run.getId());
            assertEquals(0, dead.getCurrentAttemptNo());
            assertTrue(fixture.attempts.listByTask(dead.getId()).isEmpty());
            try (WorkerRuntime worker = fixture.worker(context -> context.setResult(context.getParameters()))) {
                worker.start();
                await(() -> worker.registeredBrokerCount() == 1);
                assertTrue(fixture.apply(TaskEvent.manualRetry(dead, dead.getVersion(), Instant.now(),
                        "worker is now available", null)).isApplied());
                fixture.tasks.dispatch(fixture.store.runForTask(dead.getId()));
                TaskData recovered = fixture.awaitSuccess(run.getId()).getJobs().get(0).getTasks().get(0);
                assertEquals(dead.getExecutionId(), recovered.getExecutionId());
                assertEquals(1, recovered.getCurrentAttemptNo());
                assertEquals(1, fixture.attempts.listByTask(dead.getId()).size());
                assertEquals(0, recovered.getRetryCount());
            }
        }
    }

    @Test
    void deadTaskManualRetryPreservesIdentityAndHistoryWhileRejectingOldResults() throws Exception {
        List<ContextSnapshot> observed = new CopyOnWriteArrayList<>();
        try (Fixture fixture = new Fixture();
             WorkerRuntime worker = fixture.worker(context -> {
                 observed.add(new ContextSnapshot(context));
                 if (context.getAttemptNo() == 1) {
                     throw new IllegalStateException("manual recovery required");
                 }
                 context.setResult(context.getParameters());
             })) {
            worker.start();
            await(() -> worker.registeredBrokerCount() == 1);
            RunData run = fixture.triggers.fire(fixture.trigger(fixture.configuration("SINGLE", 0, "{\"value\":17}")));
            TaskData dead = fixture.awaitDead(run.getId());
            assertEquals(1, dead.getCurrentAttemptNo());
            TaskAttempt original = fixture.attempts.find(dead.getId(), 1).orElseThrow();
            assertEquals(AttemptStatus.FAILED, original.getStatus());

            fixture.tasks.permitWhile(() -> false);
            assertTrue(fixture.apply(TaskEvent.manualRetry(dead, dead.getVersion(),
                    Instant.now(), "operator verified dependency", "integration operator")).isApplied());
            TaskData ready = fixture.store.runForTask(dead.getId()).getJobs().get(0).getTasks().get(0);
            assertEquals("READY", ready.getStatus());
            assertEquals(TransitionDisposition.REJECTED, fixture.apply(TaskEvent.report(
                    TaskEvent.Type.SUCCESS, dead.getId(), dead.getJobId(), dead.getExecutionId(), 1, Math.max(1, dead.getLastFencingToken()),
                    dead.getWorkerId(), Instant.now(), "{}", null, null, true, null)).getDisposition());
            fixture.tasks.permitWhile(() -> true);
            fixture.tasks.dispatch(fixture.store.runForTask(dead.getId()));
            RunData completed = fixture.awaitSuccess(run.getId());
            TaskData recovered = completed.getJobs().get(0).getTasks().get(0);
            assertEquals(dead.getExecutionId(), recovered.getExecutionId());
            assertEquals(0, recovered.getRetryCount());
            assertEquals(2, recovered.getCurrentAttemptNo());
            assertEquals(2, observed.size());
            assertContext(observed.get(0), completed, completed.getJobs().get(0), recovered, 1, "{\"value\":17}");
            assertContext(observed.get(1), completed, completed.getJobs().get(0), recovered, 2, "{\"value\":17}");
            assertEquals(original.getFinishedTime(), fixture.attempts.find(dead.getId(), 1).orElseThrow().getFinishedTime());
            assertAttemptHistory(fixture, recovered, observed);
            assertEquals(TransitionDisposition.REJECTED, fixture.apply(TaskEvent.report(
                    TaskEvent.Type.FAILED, dead.getId(), dead.getJobId(), dead.getExecutionId(), 1, Math.max(1, dead.getLastFencingToken()),
                    dead.getWorkerId(), Instant.now(), null, "manual recovery required", null, true, null))
                    .getDisposition());
            assertEquals(recovered.getVersion(), fixture.store.runForTask(dead.getId()).getJobs().get(0)
                    .getTasks().get(0).getVersion());
        }
    }

    @Test
    void manualOpportunityDoesNotRestoreUnusedAutomaticBudgetAfterConfirmedTimeout() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (Fixture fixture = new Fixture();
             WorkerRuntime worker = fixture.worker(context -> {
                 if (calls.incrementAndGet() == 1) {
                     Thread.sleep(10000);
                 }
                 throw new IllegalStateException("manual opportunity failed once");
             })) {
            worker.start();
            await(() -> worker.registeredBrokerCount() == 1);
            ExecutorConfiguration configuration = Json.read(Json.write(Map.of(
                    "applicationName", fixture.app, "executorName", "execute", "timeoutMillis", 1200,
                    "retry", Map.of("maxRetry", 3, "retryIntervalMillis", 10))), ExecutorConfiguration.class);
            RunData run = fixture.triggers.fire(fixture.trigger(configuration));
            TaskData dead = fixture.awaitDead(run.getId());
            assertEquals(0, dead.getRetryCount());
            assertEquals(AttemptStatus.TIMED_OUT, fixture.attempts.find(dead.getId(), 1).orElseThrow().getStatus());
            assertTrue(fixture.apply(TaskEvent.manualRetry(dead, dead.getVersion(),
                    Instant.now(), "retry after confirmed stop", null)).isApplied());
            fixture.tasks.dispatch(fixture.store.runForTask(dead.getId()));
            TaskData failedAgain = fixture.awaitDead(run.getId());
            assertEquals(2, calls.get());
            assertEquals(2, failedAgain.getCurrentAttemptNo());
            assertEquals(0, failedAgain.getRetryCount(), "Manual failure must not replenish unused automatic retries");
            assertNull(failedAgain.getNextRetryAt());
            assertEquals(AttemptStatus.FAILED, fixture.attempts.find(dead.getId(), 2).orElseThrow().getStatus());
        }
    }

    @Test
    void broadcastManualRetryExecutesOnlyTheFailedFixedTarget() throws Exception {
        AtomicInteger successfulTargetCalls = new AtomicInteger();
        AtomicInteger recoveredTargetCalls = new AtomicInteger();
        try (Fixture fixture = new Fixture();
             WorkerRuntime successful = fixture.worker(context -> successfulTargetCalls.incrementAndGet());
             WorkerRuntime failed = fixture.worker(context -> {
                 if (recoveredTargetCalls.incrementAndGet() == 1) {
                     throw new IllegalStateException("one target needs manual retry");
                 }
             })) {
            successful.start();
            failed.start();
            await(() -> successful.registeredBrokerCount() == 1 && failed.registeredBrokerCount() == 1);
            RunData run = fixture.triggers.fire(fixture.trigger(fixture.configuration("BROADCAST", 0, "{}")));
            await(() -> "FAILED".equals(fixture.store.getRun(run.getId()).getStatus()));
            RunData finished = fixture.store.getRun(run.getId());
            TaskData dead = finished.getJobs().get(0).getTasks().stream()
                    .filter(task -> "DEAD".equals(task.getStatus())).findFirst().orElseThrow();
            TaskData preserved = finished.getJobs().get(0).getTasks().stream()
                    .filter(task -> "SUCCESS".equals(task.getStatus())).findFirst().orElseThrow();
            assertTrue(fixture.apply(TaskEvent.manualRetry(dead, dead.getVersion(),
                    Instant.now(), "repair one broadcast target", null)).isApplied());
            fixture.tasks.dispatch(fixture.store.runForTask(dead.getId()));
            RunData completed = fixture.awaitSuccess(run.getId());
            TaskData recovered = completed.getJobs().get(0).getTasks().stream()
                    .filter(task -> task.getId().equals(dead.getId())).findFirst().orElseThrow();
            assertEquals(dead.getTargetWorkerId(), recovered.getWorkerId());
            assertEquals(dead.getExecutionId(), recovered.getExecutionId());
            assertEquals(2, fixture.attempts.listByTask(dead.getId()).size());
            assertEquals(1, fixture.attempts.listByTask(preserved.getId()).size());
            assertEquals(1, successfulTargetCalls.get());
            assertEquals(2, recoveredTargetCalls.get());
        }
    }

    @Test
    void workflowManualRecoveryReleasesBlockedSuccessorUsingOriginalRun() throws Exception {
        List<ContextSnapshot> observed = new CopyOnWriteArrayList<>();
        try (Fixture fixture = new Fixture();
             WorkerRuntime worker = fixture.worker(context -> {
                 observed.add(new ContextSnapshot(context));
                 if (context.getParameters().path("step").asInt() == 1 && context.getAttemptNo() == 1) {
                     throw new IllegalStateException("first workflow node needs recovery");
                 }
             })) {
            worker.start();
            await(() -> worker.registeredBrokerCount() == 1);
            WorkflowService workflows = new WorkflowService(fixture.store, Clock.systemUTC());
            String id = workflows.create("manual workflow recovery", "P2-M5").getId();
            workflows.saveDraft(id, Json.read("""
                    {"nodes":[{"nodeKey":"start","type":"START"},
                      {"nodeKey":"first","type":"EXECUTOR","executor":{"applicationName":"%s","executorName":"execute","parameters":{"step":1}}},
                      {"nodeKey":"second","type":"EXECUTOR","executor":{"applicationName":"%s","executorName":"execute","parameters":{"step":2}}},
                      {"nodeKey":"end","type":"END"}],
                     "edges":[{"sourceNodeKey":"start","targetNodeKey":"first"},
                       {"sourceNodeKey":"first","targetNodeKey":"second"},
                       {"sourceNodeKey":"second","targetNodeKey":"end"}]}
                    """.formatted(fixture.app, fixture.app), WorkflowConfiguration.class));
            int revision = workflows.publish(id);
            ExecutorConfiguration target = Json.read(Json.write(Map.of("targetType", "WORKFLOW",
                    "workflowId", id, "workflowRevision", revision)), ExecutorConfiguration.class);
            RunData run = fixture.triggers.fire(fixture.trigger(target));
            await(() -> "FAILED".equals(fixture.store.getRun(run.getId()).getStatus()));
            RunData initial = fixture.store.getRun(run.getId());
            JobData blocked = initial.getJobs().stream().filter(job -> "second".equals(job.getNodeKey()))
                    .findFirst().orElseThrow();
            assertTrue(blocked.getTasks().isEmpty());
            TaskData dead = initial.getJobs().stream().filter(job -> "first".equals(job.getNodeKey()))
                    .findFirst().orElseThrow().getTasks().get(0);
            assertTrue(fixture.apply(TaskEvent.manualRetry(dead, dead.getVersion(),
                    Instant.now(), "restore predecessor", "test operator")).isApplied());
            fixture.tasks.dispatch(fixture.store.runForTask(dead.getId()));
            RunData completed = fixture.awaitSuccess(run.getId());
            JobData successor = completed.getJobs().stream().filter(job -> "second".equals(job.getNodeKey()))
                    .findFirst().orElseThrow();
            assertEquals(blocked.getId(), successor.getId());
            assertEquals(1, successor.getTasks().size());
            assertEquals(3, observed.size());
            assertTrue(observed.stream().allMatch(snapshot -> snapshot.runId.equals(run.getId())));
            assertEquals(2, fixture.attempts.listByTask(dead.getId()).size());
        }
    }

    @Test
    void manualRecoveryOfBranchedWorkflowKeepsSuccessfulBranch() throws Exception {
        assertManualForkRecovery(false);
    }

    @Test
    void manualRecoveryOfDiamondWaitsForBothFailedPredecessorsAndReleasesJoinOnce() throws Exception {
        assertManualForkRecovery(true);
    }

    private void assertManualForkRecovery(boolean diamond) throws Exception {
        List<ContextSnapshot> observed = new CopyOnWriteArrayList<>();
        try (Fixture fixture = new Fixture();
             WorkerRuntime worker = fixture.worker(context -> {
                 observed.add(new ContextSnapshot(context));
                 int step = context.getParameters().path("step").asInt();
                 if (context.getAttemptNo() == 1 && (step == 1 || (diamond && step == 2))) {
                     throw new IllegalStateException("predecessor requires manual recovery");
                 }
             })) {
            worker.start();
            await(() -> worker.registeredBrokerCount() == 1);
            WorkflowService workflows = new WorkflowService(fixture.store, Clock.systemUTC());
            String id = workflows.create("manual fork recovery", "P2-M5").getId();
            String graph = """
                    {"nodes":[{"nodeKey":"start","type":"START"},
                      {"nodeKey":"left","type":"EXECUTOR","executor":{"applicationName":"%s","executorName":"execute","parameters":{"step":1}}},
                      {"nodeKey":"right","type":"EXECUTOR","executor":{"applicationName":"%s","executorName":"execute","parameters":{"step":2}}},
                      {"nodeKey":"success","type":"EXECUTOR","executor":{"applicationName":"%s","executorName":"execute","parameters":{"step":4}}},
                      {"nodeKey":"join","type":"EXECUTOR","executor":{"applicationName":"%s","executorName":"execute","parameters":{"step":3}}},
                      {"nodeKey":"end","type":"END"}],
                     "edges":[{"sourceNodeKey":"start","targetNodeKey":"left"},
                       {"sourceNodeKey":"start","targetNodeKey":"right"},
                       {"sourceNodeKey":"start","targetNodeKey":"success"},
                       {"sourceNodeKey":"left","targetNodeKey":"join"},
                       %s
                       {"sourceNodeKey":"success","targetNodeKey":"end"},
                       {"sourceNodeKey":"join","targetNodeKey":"end"}]}
                    """.formatted(fixture.app, fixture.app, fixture.app, fixture.app,
                    diamond ? "{\"sourceNodeKey\":\"right\",\"targetNodeKey\":\"join\"},"
                            : "{\"sourceNodeKey\":\"right\",\"targetNodeKey\":\"end\"},");
            workflows.saveDraft(id, Json.read(graph, WorkflowConfiguration.class));
            int revision = workflows.publish(id);
            ExecutorConfiguration target = Json.read(Json.write(Map.of("targetType", "WORKFLOW",
                    "workflowId", id, "workflowRevision", revision)), ExecutorConfiguration.class);
            RunData run = fixture.triggers.fire(fixture.trigger(target));
            await(() -> "FAILED".equals(fixture.store.getRun(run.getId()).getStatus()));
            TaskData left = nodeTask(fixture.store.getRun(run.getId()), "left");
            TaskData successful = nodeTask(fixture.store.getRun(run.getId()), "success");
            assertEquals("SUCCESS", successful.getStatus());
            assertTrue(fixture.apply(TaskEvent.manualRetry(left, left.getVersion(),
                    Instant.now(), "restore left branch", null)).isApplied());
            fixture.tasks.dispatch(fixture.store.runForTask(left.getId()));
            if (diamond) {
                await(() -> "FAILED".equals(fixture.store.getRun(run.getId()).getStatus()));
                RunData intermediate = fixture.store.getRun(run.getId());
                assertEquals("SUCCESS", nodeTask(intermediate, "left").getStatus());
                assertTrue(intermediate.getJobs().stream().filter(job -> "join".equals(job.getNodeKey()))
                        .findFirst().orElseThrow().getTasks().isEmpty());
                TaskData right = nodeTask(intermediate, "right");
                assertTrue(fixture.apply(TaskEvent.manualRetry(right, right.getVersion(),
                        Instant.now(), "restore right branch", null)).isApplied());
                fixture.tasks.dispatch(fixture.store.runForTask(right.getId()));
            }
            RunData completed = fixture.awaitSuccess(run.getId());
            assertEquals(successful.getId(), nodeTask(completed, "success").getId());
            assertEquals(1, fixture.attempts.listByTask(successful.getId()).size());
            assertEquals(1, completed.getJobs().stream().filter(job -> "join".equals(job.getNodeKey()))
                    .findFirst().orElseThrow().getTasks().size());
            long joinCalls = observed.stream().filter(value -> parse(value.parameters).path("step").asInt() == 3).count();
            assertEquals(1, joinCalls);
            assertEquals(1, observed.stream().filter(value -> parse(value.parameters).path("step").asInt() == 4).count());
            assertEquals(diamond ? 6 : 5, observed.size());
        }
    }

    private static TaskData nodeTask(RunData run, String key) {
        return run.getJobs().stream().filter(job -> key.equals(job.getNodeKey()))
                .findFirst().orElseThrow().getTasks().get(0);
    }

    @Test
    void retriesExposeStableLogicalIdentityAndPersistedAttemptNumbers() throws Exception {
        List<ContextSnapshot> observed = new CopyOnWriteArrayList<>();
        AtomicInteger calls = new AtomicInteger();
        try (Fixture fixture = new Fixture()) {
            TaskExecutor executor = context -> {
                observed.add(new ContextSnapshot(context));
                if (calls.incrementAndGet() == 1) {
                    throw new IllegalStateException("first business attempt failed");
                }
                context.setResult(context.getParameters());
            };
            try (WorkerRuntime worker = fixture.worker(executor)) {
                worker.start();
                await(() -> worker.registeredBrokerCount() == 1);
                String trigger = fixture.trigger(fixture.configuration("SINGLE", 1, "{\"value\":42}"));
                RunData run = fixture.triggers.fire(trigger);
                RunData completed = fixture.awaitSuccess(run.getId());

                assertEquals(2, calls.get());
                assertEquals(2, observed.size());
                JobData job = completed.getJobs().get(0);
                TaskData task = job.getTasks().get(0);
                assertContext(observed.get(0), completed, job, task, 1, "{\"value\":42}");
                assertContext(observed.get(1), completed, job, task, 2, "{\"value\":42}");
                assertEquals(2, task.getCurrentAttemptNo());
                assertNotEquals(task.getId(), task.getExecutionId());
                assertNotEquals(job.getId(), task.getExecutionId());
                assertNotEquals(completed.getId(), task.getExecutionId());
                assertAttemptHistory(fixture, task, observed);
            }
        }
    }

    @Test
    void exponentialRetriesPersistDueTimesAndKeepThePublishedRunPolicy() throws Exception {
        List<ContextSnapshot> observed = new CopyOnWriteArrayList<>();
        try (Fixture fixture = new Fixture();
             WorkerRuntime worker = fixture.worker(context -> {
                 observed.add(new ContextSnapshot(context));
                 if (context.getAttemptNo() < 3) {
                     throw new IllegalStateException("retry exponential policy");
                 }
             })) {
            worker.start();
            await(() -> worker.registeredBrokerCount() == 1);
            String trigger = fixture.trigger(fixture.exponentialConfiguration("SINGLE", 3));
            RunData run = fixture.triggers.fire(trigger);
            await(() -> "RETRY_WAIT".equals(fixture.store.getRun(run.getId()).getJobs().get(0)
                    .getTasks().get(0).getStatus()));
            TaskData waiting = fixture.store.getRun(run.getId()).getJobs().get(0).getTasks().get(0);
            assertNotNull(waiting.getNextRetryAt());
            TaskAttempt first = fixture.attempts.find(waiting.getId(), 1).orElseThrow();
            assertEquals(700, Duration.between(first.getFinishedTime(), waiting.getNextRetryAt()).toMillis());
            assertEquals(1, fixture.attempts.listByTask(waiting.getId()).size(),
                    "Waiting for backoff must not create an Attempt");

            // Publishing a new no-retry revision must not change this Run's frozen retry policy.
            fixture.triggers.saveDraft(trigger, fixture.configuration("SINGLE", 0, "{}"));
            fixture.triggers.publish(trigger);
            RunData completed = fixture.awaitSuccess(run.getId());
            TaskData task = completed.getJobs().get(0).getTasks().get(0);
            List<TaskAttempt> history = fixture.attempts.listByTask(task.getId());
            assertEquals(3, history.size());
            assertEquals(List.of(1, 2, 3), observed.stream().map(value -> value.attemptNo).toList());
            assertTrue(observed.stream().allMatch(value -> value.executionId.equals(task.getExecutionId())));
            assertFalse(history.get(1).getStartedTime().isBefore(waiting.getNextRetryAt()));
            assertTrue(Duration.between(history.get(1).getFinishedTime(), history.get(2).getStartedTime())
                    .toMillis() >= 1400, "Second retry must respect doubled persisted backoff");
        }
    }

    @Test
    void noCandidateConsumesExponentialBudgetWithoutCreatingPhysicalAttempts() throws Exception {
        try (Fixture fixture = new Fixture()) {
            RunData run = fixture.triggers.fire(fixture.trigger(fixture.exponentialConfiguration("SINGLE", 3)));
            await(() -> "RETRY_WAIT".equals(fixture.store.getRun(run.getId()).getJobs().get(0)
                    .getTasks().get(0).getStatus()));
            TaskData waiting = fixture.store.getRun(run.getId()).getJobs().get(0).getTasks().get(0);
            assertNotNull(waiting.getNextRetryAt());
            assertEquals(0, waiting.getCurrentAttemptNo());
            assertTrue(fixture.attempts.listByTask(waiting.getId()).isEmpty());
            await(() -> "FAILED".equals(fixture.store.getRun(run.getId()).getStatus()));
            TaskData exhausted = fixture.store.getRun(run.getId()).getJobs().get(0).getTasks().get(0);
            assertEquals("DEAD", exhausted.getStatus());
            assertEquals(2, exhausted.getRetryCount(), "maxAttempts=3 permits two logical retries");
            assertEquals(0, exhausted.getCurrentAttemptNo());
            assertTrue(fixture.attempts.listByTask(exhausted.getId()).isEmpty());
            assertNull(exhausted.getNextRetryAt());
        }
    }

    @Test
    void exponentialMaxAttemptsStopsAfterTheConfiguredPhysicalAttemptBudget() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (Fixture fixture = new Fixture();
             WorkerRuntime worker = fixture.worker(context -> {
                 calls.incrementAndGet();
                 throw new IllegalStateException("exhaust exponential retry budget");
             })) {
            worker.start();
            await(() -> worker.registeredBrokerCount() == 1);
            RunData run = fixture.triggers.fire(fixture.trigger(fixture.exponentialConfiguration("SINGLE", 2)));
            await(() -> "FAILED".equals(fixture.store.getRun(run.getId()).getStatus()));
            TaskData task = fixture.store.getRun(run.getId()).getJobs().get(0).getTasks().get(0);
            assertEquals("DEAD", task.getStatus());
            assertEquals(2, calls.get());
            assertEquals(1, task.getRetryCount());
            assertEquals(2, task.getCurrentAttemptNo());
            assertEquals(List.of(AttemptStatus.FAILED, AttemptStatus.FAILED), fixture.attempts.listByTask(task.getId())
                    .stream().map(TaskAttempt::getStatus).toList());
            assertNull(task.getNextRetryAt());
        }
    }

    @Test
    void broadcastRetriesApplyExponentialBudgetIndependentlyToEachTarget() throws Exception {
        TaskExecutor executor = context -> {
            if (context.getAttemptNo() == 1) {
                throw new IllegalStateException("each broadcast target fails once");
            }
        };
        try (Fixture fixture = new Fixture();
             WorkerRuntime first = fixture.worker(executor);
             WorkerRuntime second = fixture.worker(executor)) {
            first.start();
            second.start();
            await(() -> first.registeredBrokerCount() == 1 && second.registeredBrokerCount() == 1);
            RunData completed = fixture.awaitSuccess(fixture.triggers.fire(
                    fixture.trigger(fixture.exponentialConfiguration("BROADCAST", 2))).getId());
            assertEquals(2, completed.getJobs().get(0).getTasks().size());
            for (TaskData task : completed.getJobs().get(0).getTasks()) {
                List<TaskAttempt> history = fixture.attempts.listByTask(task.getId());
                assertEquals(2, history.size());
                assertEquals(AttemptStatus.FAILED, history.get(0).getStatus());
                assertEquals(AttemptStatus.SUCCESS, history.get(1).getStatus());
                assertEquals(task.getTargetWorkerId(), task.getWorkerId());
                assertTrue(Duration.between(history.get(0).getFinishedTime(), history.get(1).getStartedTime())
                        .toMillis() >= 700);
            }
        }
    }

    @Test
    void broadcastHandlersShareRunAndJobButHaveDistinctTaskExecutionIdentities() throws Exception {
        List<ContextSnapshot> observed = new CopyOnWriteArrayList<>();
        try (Fixture fixture = new Fixture();
             WorkerRuntime first = fixture.worker(context -> {
                 observed.add(new ContextSnapshot(context));
                 context.setResult(context.getParameters());
             });
             WorkerRuntime second = fixture.worker(context -> {
                 observed.add(new ContextSnapshot(context));
                 context.setResult(context.getParameters());
             })) {
            first.start();
            second.start();
            await(() -> first.registeredBrokerCount() == 1 && second.registeredBrokerCount() == 1);
            String trigger = fixture.trigger(fixture.configuration("BROADCAST", 0, "{\"broadcast\":true}"));
            RunData completed = fixture.awaitSuccess(fixture.triggers.fire(trigger).getId());

            assertEquals(2, observed.size());
            JobData job = completed.getJobs().get(0);
            assertEquals(2, job.getTasks().size());
            for (TaskData task : job.getTasks()) {
                ContextSnapshot snapshot = observed.stream()
                        .filter(value -> value.taskId.equals(task.getId())).findFirst().orElseThrow();
                assertContext(snapshot, completed, job, task, 1, "{\"broadcast\":true}");
                assertEquals(AttemptStatus.SUCCESS, fixture.attempts.find(task.getId(), 1).orElseThrow().getStatus());
            }
            assertNotEquals(observed.get(0).taskId, observed.get(1).taskId);
            assertNotEquals(observed.get(0).executionId, observed.get(1).executionId);
        }
    }

    @Test
    void workflowNodeHandlersReceiveTheirOwnJobAndTaskWithinOneRun() throws Exception {
        List<ContextSnapshot> observed = new CopyOnWriteArrayList<>();
        try (Fixture fixture = new Fixture();
             WorkerRuntime worker = fixture.worker(context -> {
                 observed.add(new ContextSnapshot(context));
                 if (context.getAttemptNo() == 1) {
                     throw new IllegalStateException("workflow node retries independently");
                 }
                 context.setResult(context.getParameters());
             })) {
            worker.start();
            await(() -> worker.registeredBrokerCount() == 1);
            WorkflowService workflows = new WorkflowService(fixture.store, Clock.systemUTC());
            String workflowId = workflows.create("execution context workflow", "P2-M3").getId();
            String graph = """
                    {"nodes":[
                      {"nodeKey":"start","type":"START"},
                      {"nodeKey":"first","type":"EXECUTOR","executor":{"applicationName":"%s","executorName":"execute","parameters":{"step":1},"retry":{"type":"EXPONENTIAL","maxAttempts":2,"baseDelayMillis":700,"maxDelayMillis":1400,"multiplier":2,"jitterRatio":0}}},
                      {"nodeKey":"second","type":"EXECUTOR","executor":{"applicationName":"%s","executorName":"execute","parameters":{"step":2},"retry":{"type":"EXPONENTIAL","maxAttempts":2,"baseDelayMillis":700,"maxDelayMillis":1400,"multiplier":2,"jitterRatio":0}}},
                      {"nodeKey":"end","type":"END"}],
                     "edges":[
                      {"sourceNodeKey":"start","targetNodeKey":"first"},
                      {"sourceNodeKey":"first","targetNodeKey":"second"},
                      {"sourceNodeKey":"second","targetNodeKey":"end"}]}
                    """.formatted(fixture.app, fixture.app);
            workflows.saveDraft(workflowId, Json.read(graph, WorkflowConfiguration.class));
            int revision = workflows.publish(workflowId);
            ExecutorConfiguration target = Json.read(Json.write(Map.of(
                    "targetType", "WORKFLOW", "workflowId", workflowId, "workflowRevision", revision)),
                    ExecutorConfiguration.class);
            RunData completed = fixture.awaitSuccess(fixture.triggers.fire(fixture.trigger(target)).getId());

            assertEquals(4, observed.size());
            assertEquals(workflowId, completed.getWorkflowId());
            for (int step = 1; step <= 2; step++) {
                String nodeKey = step == 1 ? "first" : "second";
                JobData job = completed.getJobs().stream()
                        .filter(value -> nodeKey.equals(value.getNodeKey())).findFirst().orElseThrow();
                TaskData task = job.getTasks().get(0);
                ContextSnapshot snapshot = observed.stream()
                        .filter(value -> value.taskId.equals(task.getId()) && value.attemptNo == 2).findFirst().orElseThrow();
                assertContext(snapshot, completed, job, task, 2, "{\"step\":" + step + "}");
                assertEquals(AttemptStatus.SUCCESS, fixture.attempts.find(task.getId(), 2).orElseThrow().getStatus());
            }
            TaskData firstTask = completed.getJobs().stream().filter(value -> "first".equals(value.getNodeKey()))
                    .findFirst().orElseThrow().getTasks().get(0);
            TaskData secondTask = completed.getJobs().stream().filter(value -> "second".equals(value.getNodeKey()))
                    .findFirst().orElseThrow().getTasks().get(0);
            assertNotEquals(firstTask.getJobId(), secondTask.getJobId());
            assertNotEquals(firstTask.getExecutionId(), secondTask.getExecutionId());
            assertFalse(secondTask.getStartedTime().isBefore(firstTask.getFinishedTime()));
            for (TaskData task : List.of(firstTask, secondTask)) {
                List<TaskAttempt> history = fixture.attempts.listByTask(task.getId());
                assertEquals(2, history.size());
                assertEquals(AttemptStatus.FAILED, history.get(0).getStatus());
                assertTrue(Duration.between(history.get(0).getFinishedTime(), history.get(1).getStartedTime())
                        .toMillis() >= 700);
            }
            JsonNode completedSnapshot = Json.tree(completed);
            JsonNode successorHistory = Json.tree(fixture.attempts.listByTask(secondTask.getId()));
            for (int duplicate = 0; duplicate < 2; duplicate++) {
                assertEquals(TransitionDisposition.DUPLICATE, fixture.apply(TaskEvent.report(
                        TaskEvent.Type.SUCCESS, firstTask.getId(), firstTask.getJobId(), firstTask.getExecutionId(),
                        2, Math.max(1, firstTask.getLastFencingToken()), firstTask.getWorkerId(), Instant.now(), firstTask.getResult(), null, null,
                        false, null)).getDisposition());
            }
            assertEquals(TransitionDisposition.REJECTED, fixture.apply(TaskEvent.report(
                    TaskEvent.Type.SUCCESS, firstTask.getId(), firstTask.getJobId(), firstTask.getExecutionId(),
                    1, Math.max(1, firstTask.getLastFencingToken()), firstTask.getWorkerId(), Instant.now(), firstTask.getResult(), null, null,
                    false, null)).getDisposition());
            assertEquals(completedSnapshot, Json.tree(fixture.store.getRun(completed.getId())));
            assertEquals(successorHistory, Json.tree(fixture.attempts.listByTask(secondTask.getId())));
            assertEquals(1, fixture.store.getRun(completed.getId()).getJobs().stream()
                    .filter(job -> "second".equals(job.getNodeKey())).findFirst().orElseThrow().getTasks().size());
            assertEquals(4, observed.size(), "Repeated predecessor reports must not execute the successor again");
        }
    }

    @Test
    void committedBusinessReceiptPreventsSecondEffectWhenFirstHandlerFailsAfterCommit() throws Exception {
        List<ContextSnapshot> observed = new CopyOnWriteArrayList<>();
        AtomicInteger calls = new AtomicInteger();
        try (Fixture fixture = new Fixture()) {
            BusinessReceipt business = fixture.businessReceipt();
            TaskExecutor executor = context -> {
                observed.add(new ContextSnapshot(context));
                int invocation = calls.incrementAndGet();
                String savedResult = business.apply(context.getExecutionId(), false);
                // The business transaction has committed before the Handler reports a failure.
                if (invocation == 1) {
                    throw new IllegalStateException("simulated failure after business commit");
                }
                context.setResult(parse(savedResult));
            };
            try (WorkerRuntime worker = fixture.worker(executor)) {
                worker.start();
                await(() -> worker.registeredBrokerCount() == 1);
                String trigger = fixture.trigger(fixture.configuration("SINGLE", 1, "{\"amount\":7}"));
                RunData completed = fixture.awaitSuccess(fixture.triggers.fire(trigger).getId());

                assertEquals(2, calls.get());
                assertEquals(2, observed.size());
                JobData job = completed.getJobs().get(0);
                TaskData task = job.getTasks().get(0);
                assertContext(observed.get(0), completed, job, task, 1, "{\"amount\":7}");
                assertContext(observed.get(1), completed, job, task, 2, "{\"amount\":7}");
                assertAttemptHistory(fixture, task, observed);
                assertEquals(1, business.count("test_business_receipts"));
                assertEquals(1, business.count("test_business_effects"));
                assertEquals(1, business.jdbc.queryForObject(
                        "SELECT COUNT(*) FROM test_business_effects WHERE execution_id=?", Integer.class,
                        task.getExecutionId()));
                String savedResult = business.savedResult(task.getExecutionId());
                assertEquals(parse(savedResult), parse(task.getResult()));
                assertEquals(parse(savedResult), parse(fixture.attempts.find(task.getId(), 2).orElseThrow().getResult()));
                assertTrue(fixture.attempts.find(task.getId(), 1).orElseThrow().getErrorMessage()
                        .contains("after business commit"));
            }
        }
    }

    @Test
    void businessLocalTransactionRollsBackBothReceiptAndEffectBeforeCommit() throws Exception {
        try (Fixture fixture = new Fixture()) {
            BusinessReceipt business = fixture.businessReceipt();
            String executionId = UUID.randomUUID().toString();

            IllegalStateException failure = assertThrows(IllegalStateException.class,
                    () -> business.apply(executionId, true));
            assertEquals("simulated failure before business commit", failure.getMessage());
            assertEquals(0, business.count("test_business_receipts"));
            assertEquals(0, business.count("test_business_effects"));

            String result = business.apply(executionId, false);
            assertEquals(result, business.apply(executionId, false));
            assertEquals(1, business.count("test_business_receipts"));
            assertEquals(1, business.count("test_business_effects"));
            assertEquals(result, business.savedResult(executionId));
        }
    }

    private static void assertContext(ContextSnapshot context, RunData run, JobData job, TaskData task,
                                      int attemptNo, String parameters) {
        assertEquals(run.getId(), context.runId, "Handler must receive the persisted Run identifier");
        assertEquals(job.getId(), context.jobId);
        assertEquals(task.getId(), context.taskId);
        assertEquals(task.getExecutionId(), context.executionId);
        assertEquals(attemptNo, context.attemptNo);
        assertEquals(parse(parameters), parse(context.parameters));
    }

    private static void assertAttemptHistory(Fixture fixture, TaskData task, List<ContextSnapshot> observed) {
        List<TaskAttempt> history = fixture.attempts.listByTask(task.getId());
        assertEquals(2, history.size());
        assertEquals(AttemptStatus.FAILED, history.get(0).getStatus());
        assertEquals(AttemptStatus.SUCCESS, history.get(1).getStatus());
        for (int index = 0; index < history.size(); index++) {
            TaskAttempt attempt = history.get(index);
            assertEquals(observed.get(index).taskId, attempt.getTaskId());
            assertEquals(observed.get(index).attemptNo, attempt.getAttemptNo());
            assertNotNull(attempt.getStartedTime());
            assertNotNull(attempt.getFinishedTime());
        }
    }

    private static JsonNode parse(String value) {
        return Json.read(value, JsonNode.class);
    }

    private static void await(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        assertTrue(condition.getAsBoolean(), "condition did not become true before deadline");
    }

    /** Copies Handler-visible values without retaining the mutable result-bearing TaskContext. */
    private static final class ContextSnapshot {
        private final String runId;
        private final String jobId;
        private final String taskId;
        private final String executionId;
        private final int attemptNo;
        private final String parameters;

        private ContextSnapshot(TaskContext context) {
            runId = context.getRunId();
            jobId = context.getJobId();
            taskId = context.getTaskId();
            executionId = context.getExecutionId();
            attemptNo = context.getAttemptNo();
            parameters = Json.write(context.getParameters());
        }
    }

    /** Test-only business storage using its own local transaction manager, independent of Broker storage. */
    private static final class BusinessReceipt {
        private final JdbcTemplate jdbc;
        private final TransactionTemplate transaction;

        private BusinessReceipt(DriverManagerDataSource businessSource) {
            jdbc = new JdbcTemplate(businessSource);
            transaction = new TransactionTemplate(new DataSourceTransactionManager(businessSource));
            jdbc.execute("""
                    CREATE TABLE test_business_receipts (
                        execution_id VARCHAR(36) PRIMARY KEY,
                        saved_result TEXT
                    ) ENGINE=InnoDB
                    """);
            // No uniqueness constraint on execution_id: the receipt transaction must protect the actual effect.
            jdbc.execute("""
                    CREATE TABLE test_business_effects (
                        id BIGINT AUTO_INCREMENT PRIMARY KEY,
                        execution_id VARCHAR(36) NOT NULL,
                        amount INT NOT NULL
                    ) ENGINE=InnoDB
                    """);
        }

        private String apply(String executionId, boolean failBeforeCommit) {
            try {
                return transaction.execute(status -> {
                    jdbc.update("INSERT INTO test_business_receipts(execution_id) VALUES (?)", executionId);
                    jdbc.update("INSERT INTO test_business_effects(execution_id,amount) VALUES (?,?)", executionId, 7);
                    String result = Json.write(Map.of("executionId", executionId, "amount", 7));
                    jdbc.update("UPDATE test_business_receipts SET saved_result=? WHERE execution_id=?",
                            result, executionId);
                    if (failBeforeCommit) {
                        throw new IllegalStateException("simulated failure before business commit");
                    }
                    return result;
                });
            } catch (DuplicateKeyException alreadyCommitted) {
                // The failed insertion transaction has rolled back; reuse the committed business result.
                return savedResult(executionId);
            }
        }

        private String savedResult(String executionId) {
            return jdbc.queryForObject("SELECT saved_result FROM test_business_receipts WHERE execution_id=?",
                    String.class, executionId);
        }

        private int count(String table) {
            if (!List.of("test_business_receipts", "test_business_effects").contains(table)) {
                throw new IllegalArgumentException("Unexpected test business table");
            }
            return jdbc.queryForObject("SELECT COUNT(*) FROM " + table, Integer.class);
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final String app = "context-" + UUID.randomUUID();
        private final String schema = "p2_m3_context_" + UUID.randomUUID().toString().replace("-", "");
        private final JdbcTemplate admin;
        private final DriverManagerDataSource businessSource;
        private final dev.asteria.storage.TestBrokerResources broker;
        private final JdbcTaskStore store;
        private final TaskAttemptRepository attempts;
        private final WorkerRegistry registry;
        private final TaskService tasks;
        private final TriggerService triggers;
        private final RpcServer server;

        private Fixture() {
            String url = System.getenv("ASTERIA_TEST_MYSQL_URL");
            assertNotNull(url, "integration requires ASTERIA_TEST_MYSQL_URL");
            assertTrue(url.startsWith("jdbc:mysql://"), "integration requires a MySQL JDBC URL");
            int pathStart = url.indexOf('/', "jdbc:mysql://".length());
            assertTrue(pathStart > 0, "integration JDBC URL must include a database path");
            int queryStart = url.indexOf('?', pathStart);
            String options = queryStart < 0 ? "" : url.substring(queryStart);
            String serverUrl = url.substring(0, pathStart + 1);
            String user = System.getenv("ASTERIA_TEST_MYSQL_USER");
            String password = System.getenv().getOrDefault("ASTERIA_TEST_MYSQL_PASSWORD", "");
            admin = new JdbcTemplate(new DriverManagerDataSource(serverUrl + options, user, password));
            admin.execute("CREATE DATABASE `" + schema + "`");
            WorkerRegistry openedRegistry = null;
            TaskService openedTasks = null;
            RpcServer openedServer = null;
            dev.asteria.storage.TestBrokerResources openedBroker = null;
            try {
                String isolatedUrl = serverUrl + schema + options;
                DriverManagerDataSource brokerSource = new DriverManagerDataSource(isolatedUrl, user, password);
                businessSource = new DriverManagerDataSource(isolatedUrl, user, password);
                Flyway.configure().dataSource(brokerSource).load().migrate();
                broker = new dev.asteria.storage.TestBrokerResources(brokerSource, "test-broker", List.of("test-broker"));
                openedBroker = broker;
                store = broker.newTaskStore();
                attempts = new TaskAttemptRepository(brokerSource);
                registry = new WorkerRegistry("test-broker",
                        new JdbcRegistrationStore(brokerSource, broker.getSession()), Clock.systemUTC(), Duration.ofSeconds(30),
                        Duration.ofMillis(100));
                openedRegistry = registry;
                tasks = new TaskService(store, registry, Clock.systemUTC(), Duration.ofSeconds(5),
                        Duration.ofSeconds(30));
                openedTasks = tasks;
                triggers = new TriggerService(store, tasks, Clock.systemUTC());
                server = new RpcServer(new InetSocketAddress("127.0.0.1", 0), tasks);
                openedServer = server;
                server.start();
                tasks.start();
            } catch (RuntimeException | Error failure) {
                try {
                    closeResources(openedTasks, openedServer, openedRegistry);
                } catch (RuntimeException | Error cleanupFailure) {
                    failure.addSuppressed(cleanupFailure);
                }
                if (openedBroker != null) {
                    try {
                        openedBroker.close();
                    } catch (RuntimeException | Error cleanupFailure) {
                        failure.addSuppressed(cleanupFailure);
                    }
                }
                try {
                    admin.execute("DROP DATABASE `" + schema + "`");
                } catch (RuntimeException | Error cleanupFailure) {
                    failure.addSuppressed(cleanupFailure);
                }
                throw failure;
            }
        }

        private dev.asteria.storage.TaskTransitionResult apply(TaskEvent event) {
            return store.applyTaskEvent(event.withScope(store.admissionScope(store.runForTask(event.getTaskId()).getBucketId())));
        }

        private ExecutorConfiguration configuration(String mode, int maxRetry, String parameters) {
            return Json.read(Json.write(Map.of(
                    "applicationName", app,
                    "executorName", "execute",
                    "executionMode", mode,
                    "parameters", parse(parameters),
                    "retry", Map.of("maxRetry", maxRetry, "retryIntervalMillis", 20))), ExecutorConfiguration.class);
        }

        private ExecutorConfiguration exponentialConfiguration(String mode, int maxAttempts) {
            return Json.read(Json.write(Map.of(
                    "applicationName", app,
                    "executorName", "execute",
                    "executionMode", mode,
                    "retry", Map.of("type", "EXPONENTIAL", "maxAttempts", maxAttempts,
                            "baseDelayMillis", 700, "maxDelayMillis", 1400,
                            "multiplier", 2, "jitterRatio", 0))), ExecutorConfiguration.class);
        }

        private String trigger(ExecutorConfiguration configuration) {
            String id = triggers.create("execution context test").getId();
            triggers.saveDraft(id, configuration);
            triggers.publish(id);
            triggers.setEnabled(id, true);
            return id;
        }

        private WorkerRuntime worker(TaskExecutor executor) {
            return new WorkerRuntime(UUID.randomUUID().toString(), app, "localhost", 0, Map.of(),
                    new WorkerContext(new ExecutorRegistry(Map.of("execute", executor)), 1, 4),
                    List.of(server.address()), Duration.ofMillis(100), Duration.ofMillis(50), Duration.ofSeconds(3));
        }

        private RunData awaitSuccess(String runId) throws Exception {
            await(() -> "SUCCESS".equals(store.getRun(runId).getStatus()));
            return store.getRun(runId);
        }

        private TaskData awaitDead(String runId) throws Exception {
            await(() -> "FAILED".equals(store.getRun(runId).getStatus()));
            store.consumeScheduleFeedback(64);
            TaskData task = store.getRun(runId).getJobs().get(0).getTasks().get(0);
            assertEquals("DEAD", task.getStatus());
            return task;
        }

        private BusinessReceipt businessReceipt() {
            return new BusinessReceipt(businessSource);
        }

        @Override
        public void close() throws Exception {
            AcceptanceCleanup.closeAll(List.of(tasks, server, registry, broker,
                    () -> admin.execute("DROP DATABASE `" + schema + "`")));
        }

        private static void closeResources(TaskService tasks, RpcServer server, WorkerRegistry registry) {
            try {
                if (tasks != null) {
                    tasks.close();
                }
            } finally {
                try {
                    if (server != null) {
                        server.close();
                    }
                } finally {
                    if (registry != null) {
                        registry.close();
                    }
                }
            }
        }
    }
}
