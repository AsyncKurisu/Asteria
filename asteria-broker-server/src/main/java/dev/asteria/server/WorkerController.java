package dev.asteria.server;

import dev.asteria.broker.worker.WorkerRegistry;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Changes administrative eligibility without interrupting Worker execution or connectivity. */
@RestController
@RequestMapping("/api/v1/workers")
public final class WorkerController {
    private final WorkerRegistry registry;

    public WorkerController(WorkerRegistry registry) {
        this.registry = registry;
    }

    @PostMapping("/{workerId}/enable")
    public ResponseEntity<Void> enable(@PathVariable String workerId) {
        registry.setEnabled(workerId, true);
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/{workerId}/disable")
    public ResponseEntity<Void> disable(@PathVariable String workerId) {
        registry.setEnabled(workerId, false);
        return ResponseEntity.noContent().build();
    }
}
