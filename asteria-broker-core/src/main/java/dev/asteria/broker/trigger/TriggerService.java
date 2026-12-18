package dev.asteria.broker.trigger;

import dev.asteria.broker.task.TaskService;
import dev.asteria.common.json.Json;
import dev.asteria.common.time.Times;
import dev.asteria.storage.JdbcTaskStore;
import dev.asteria.storage.RunData;
import dev.asteria.storage.ScheduleDefinition;
import dev.asteria.storage.TriggerData;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;

/** Trigger draft/publication commands and manual execution entry point. */
public final class TriggerService {
    private final JdbcTaskStore store;
    private final TaskService tasks;
    private final Clock clock;

    public TriggerService(JdbcTaskStore store, TaskService tasks, Clock clock) {
        this.store = Objects.requireNonNull(store);
        this.tasks = Objects.requireNonNull(tasks);
        this.clock = Objects.requireNonNull(clock);
    }

    public TriggerData create(String name) {
        return store.getTrigger(store.createTrigger(name, clock.instant()));
    }

    public TriggerData get(String id) {
        return store.getTrigger(id);
    }

    public void saveDraft(String id, ExecutorConfiguration configuration) {
        store.saveDraft(id, Json.write(Objects.requireNonNull(configuration, "Configuration required")), clock.instant());
    }

    public int publish(String id) {
        Instant now = clock.instant();
        return store.publishScheduled(id, draft -> {
            ExecutorConfiguration configuration = Json.read(draft, ExecutorConfiguration.class);
            configuration.validate();
            ScheduleConfiguration schedule = configuration.getSchedule();
            Instant next = switch (schedule.getType()) {
                case "CRON" -> Times.nextCronExecution(schedule.getNormalizedCron(), now,
                        java.time.ZoneId.of(schedule.getTimeZone()));
                case "FIXED_RATE", "FIXED_DELAY" -> now.plusMillis(schedule.getInitialDelayMillis());
                default -> null;
            };
            return new ScheduleDefinition(schedule.getType(), schedule.getNormalizedCron(), schedule.getTimeZone(),
                    schedule.getIntervalMillis(), schedule.getInitialDelayMillis(), next);
        }, now);
    }

    public void setEnabled(String id, boolean enabled) {
        store.setEnabled(id, enabled, clock.instant());
    }

    /** Persists the Run/Job/Task before handing the committed run to the dispatcher. */
    public RunData fire(String id) {
        return fire(id, null);
    }

    public RunData fire(String id, String requestKey) {
        if (requestKey != null) {
            RunData accepted = store.acceptedRun(requestKey);
            if (accepted != null) {
                return replay(id, accepted);
            }
        }
        if (!tasks.isActive()) {
            throw new dev.asteria.storage.BrokerFencedException("Broker is not ready");
        }
        RunData run;
        try {
            run = store.createRun(id, clock.instant(), tasks::broadcastTargets, requestKey);
        } catch (org.springframework.dao.DuplicateKeyException | dev.asteria.storage.DelayedBacklogFullException race) {
            RunData accepted = requestKey == null ? null : store.acceptedRun(requestKey);
            if (accepted == null) {
                throw race;
            }
            return replay(id, accepted);
        }
        tasks.dispatch(run);
        return run;
    }

    private static RunData replay(String id, RunData accepted) {
        if (!id.equals(accepted.getTriggerId())) {
            throw new IllegalStateException("Idempotency-Key already accepted for a different trigger");
        }
        return accepted;
    }
}
