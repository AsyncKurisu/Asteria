package dev.asteria.broker;

import dev.asteria.broker.trigger.ExecutorConfiguration;
import dev.asteria.broker.trigger.ScheduleConfiguration;
import dev.asteria.common.json.Json;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ScheduleConfigurationTest {
    @Test
    void missingScheduleAndExplicitManualBothRepresentManualTrigger() {
        ExecutorConfiguration legacy = Json.read("{\"applicationName\":\"orders\",\"executorName\":\"charge\"}",
                ExecutorConfiguration.class);
        ExecutorConfiguration manual = Json.read("{\"applicationName\":\"orders\",\"executorName\":\"charge\","
                + "\"schedule\":{\"type\":\"MANUAL\"}}", ExecutorConfiguration.class);

        assertEquals("MANUAL", legacy.getSchedule().getType());
        assertEquals("MANUAL", manual.getSchedule().getType());
        legacy.validate();
        manual.validate();
    }

    @Test
    void validatesCronAndIntervalSchedulesAtPublicationTime() {
        ScheduleConfiguration cron = new ScheduleConfiguration("CRON", "0 */5 * * * *", null, "UTC", null);
        ScheduleConfiguration fixedRate = new ScheduleConfiguration("FIXED_RATE", null, 1000L, "UTC", 0L);
        ScheduleConfiguration invalidCron = new ScheduleConfiguration("CRON", "not cron", null, "UTC", null);
        ScheduleConfiguration invalidInterval = new ScheduleConfiguration("FIXED_DELAY", null, 0L, "UTC", null);

        cron.validate();
        fixedRate.validate();
        assertThrows(IllegalArgumentException.class, invalidCron::validate);
        assertThrows(IllegalArgumentException.class, invalidInterval::validate);
    }
}
