package dev.asteria.test;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

/** Negative evidence must never establish a database-idle source. */
class SourceDatabaseVisibilityTest {
    @Test
    void acceptsTheObserverAndKnownBrokersIncludingTheGlobalSourceSessionSet() {
        List<Map<String, Object>> rows = complete();
        Map<String, Object> global = session(4, "source");
        global.put("schema_name", null);
        rows.add(global);
        assertEquals(Set.of(2L, 4L), visible(rows));
    }

    @Test
    void missingSourceAttributeCannotDisappearBehindAnAttributedSourceConnection() {
        List<Map<String, Object>> rows = complete();
        rows.add(session(4, null));
        assertThrows(AssertionError.class, () -> visible(rows));
    }

    @Test
    void onlyTheCurrentObserverMayBeUnattributed() {
        List<Map<String, Object>> rows = complete();
        rows.get(2).put("pid", "unknown-broker");
        assertThrows(AssertionError.class, () -> visible(rows));
    }

    @Test
    void anAttributedSourceMustHaveBothProcessAndThreadVisibility() {
        for (String field : List.of("processlist_id", "thread_id", "thread_connection_id")) {
            List<Map<String, Object>> rows = complete();
            rows.get(1).put(field, null);
            assertThrows(AssertionError.class, () -> visible(rows), field);
        }
    }

    @Test
    void aNullProcessOrThreadCommandIsUnavailableEvidence() {
        for (String field : List.of("command", "thread_command")) {
            List<Map<String, Object>> rows = complete();
            rows.get(1).put(field, null);
            assertThrows(AssertionError.class, () -> visible(rows), field);
        }
    }

    @Test
    void aMissingOrDisabledThreadInstrumentCannotProveQuiescence() {
        for (String state : new String[] {null, "NO"}) {
            List<Map<String, Object>> rows = complete();
            rows.get(1).put("instrumented", state);
            assertThrows(AssertionError.class, () -> visible(rows));
        }
    }

    @Test
    void theObserverAndAnActualSourceSessionMustBothBeVisible() {
        List<Map<String, Object>> noObserver = complete();
        noObserver.remove(0);
        assertThrows(AssertionError.class, () -> visible(noObserver));
        List<Map<String, Object>> noSource = complete();
        noSource.remove(1);
        assertThrows(AssertionError.class, () -> visible(noSource));
    }

    private static Set<Long> visible(List<Map<String, Object>> rows) {
        return BrokerRebalanceE2ETest.requireVisibleSourceConnections(rows, Set.of("source", "peer"), 1, "source");
    }

    private static List<Map<String, Object>> complete() {
        return new ArrayList<>(List.of(session(1, null), session(2, "source"), session(3, "peer")));
    }

    private static Map<String, Object> session(long id, String pid) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("connection_id", id);
        row.put("processlist_id", id);
        row.put("thread_id", id + 100);
        row.put("thread_connection_id", id);
        row.put("schema_name", "fixture_schema");
        row.put("pid", pid);
        row.put("command", "Sleep");
        row.put("thread_command", "Sleep");
        row.put("instrumented", "YES");
        return row;
    }
}
