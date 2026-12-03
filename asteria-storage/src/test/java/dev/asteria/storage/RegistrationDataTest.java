package dev.asteria.storage;

import org.junit.jupiter.api.Test;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import static org.junit.jupiter.api.Assertions.*;

class RegistrationDataTest {
    @Test
    void registrationOwnsItsCollectionsAndRejectsInvalidCapacity() {
        Set<String> values = new HashSet<>(Set.of("east"));
        Map<String, Set<String>> tags = new HashMap<>(Map.of("region", values));
        WorkerRegistration data = new WorkerRegistration("worker", "app", "localhost", 0,
                Set.of("orders"), tags, 2, 3);
        values.clear();
        tags.clear();
        assertEquals(Set.of("east"), data.getTags().get("region"));
        assertThrows(UnsupportedOperationException.class, () -> data.getTags().clear());
        assertThrows(IllegalArgumentException.class, () -> new WorkerRegistration("w", "a", "h", 0,
                Set.of("e"), Map.of(), 0, 1));
    }
}
