package dev.asteria.server;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import dev.asteria.broker.workflow.WorkflowConfiguration;
import dev.asteria.broker.workflow.WorkflowService;
import dev.asteria.storage.WorkflowData;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/workflows")
public final class WorkflowController {
    private final WorkflowService workflows;

    public WorkflowController(WorkflowService workflows) {
        this.workflows = workflows;
    }

    @PostMapping
    public ResponseEntity<WorkflowData> create(@RequestBody Metadata request) {
        WorkflowData workflow = workflows.create(request.getName(), request.getDescription());
        return ResponseEntity.created(URI.create("/api/v1/workflows/" + workflow.getId())).body(workflow);
    }

    @GetMapping("/{id}")
    public WorkflowData get(@PathVariable("id") String id) {
        return workflows.get(id);
    }

    @PutMapping("/{id}/metadata")
    public WorkflowData update(@PathVariable("id") String id, @RequestBody Metadata request) {
        return workflows.update(id, request.getName(), request.getDescription());
    }

    @PutMapping("/{id}/draft")
    public WorkflowData saveDraft(@PathVariable("id") String id, @RequestBody WorkflowConfiguration configuration) {
        return workflows.saveDraft(id, configuration);
    }

    @PostMapping("/{id}/publish")
    public Map<String, Integer> publish(@PathVariable("id") String id) {
        return Map.of("revision", workflows.publish(id));
    }

    public static final class Metadata {
        private final String name;
        private final String description;

        @JsonCreator
        public Metadata(@JsonProperty("name") String name, @JsonProperty("description") String description) {
            this.name = name;
            this.description = description;
        }

        public String getName() { return name; }
        public String getDescription() { return description; }
    }
}
