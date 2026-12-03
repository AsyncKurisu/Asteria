package dev.asteria.common.time;

import com.cronutils.model.Cron;
import com.cronutils.model.CronType;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.model.time.ExecutionTime;
import com.cronutils.parser.CronParser;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Objects;

/** Time calculations shared by schedule configuration and Broker schedule scanning. */
public final class Times {
    private static final CronParser QUARTZ_PARSER = new CronParser(
            CronDefinitionBuilder.instanceDefinitionFor(CronType.QUARTZ));

    private Times() {
    }

    /** Normalizes five-field cron expressions by adding a zero seconds field. */
    public static String normalizeCron(String expression) {
        if (expression == null || expression.isBlank()) {
            throw new IllegalArgumentException("Cron expression required");
        }
        String trimmed = expression.trim();
        int fields = trimmed.split("\\s+").length;
        String normalized;
        if (fields == 5) {
            normalized = "0 " + trimmed;
        } else if (fields == 6) {
            normalized = trimmed;
        } else {
            throw new IllegalArgumentException("Cron expression must contain five or six fields");
        }
        parseCron(normalized);
        return normalized;
    }

    /** Returns the next matching instant after {@code after} in the supplied zone. */
    public static Instant nextCronExecution(String expression, Instant after, ZoneId zone) {
        String normalized = normalizeCron(expression);
        ZonedDateTime zonedAfter = Objects.requireNonNull(after, "Reference instant required")
                .atZone(Objects.requireNonNull(zone, "Time zone required"));
        return ExecutionTime.forCron(parseCron(normalized)).nextExecution(zonedAfter)
                .map(ZonedDateTime::toInstant)
                .orElseThrow(() -> new IllegalArgumentException("Cron expression has no next execution"));
    }

    private static Cron parseCron(String normalized) {
        String[] fields = normalized.split("\\s+");
        if (!"?".equals(fields[3]) && !"?".equals(fields[5])) {
            if ("*".equals(fields[3])) {
                fields[3] = "?";
            } else if ("*".equals(fields[5])) {
                fields[5] = "?";
            }
        }
        Cron cron = QUARTZ_PARSER.parse(String.join(" ", fields));
        cron.validate();
        return cron;
    }
}
