CREATE TABLE ast_schedules (
    id CHAR(36) NOT NULL PRIMARY KEY,
    trigger_id CHAR(36) NOT NULL,
    revision INT NOT NULL,
    type VARCHAR(20) NOT NULL,
    cron_expression VARCHAR(255) NULL,
    time_zone VARCHAR(64) NOT NULL,
    interval_ms BIGINT NULL,
    initial_delay_ms BIGINT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    next_fire_time_ms BIGINT NULL,
    UNIQUE KEY uq_schedule_trigger_revision (trigger_id, revision),
    CONSTRAINT chk_schedule_type CHECK (type IN ('MANUAL', 'CRON', 'FIXED_RATE', 'FIXED_DELAY')),
    FOREIGN KEY (trigger_id, revision) REFERENCES ast_trigger_revisions(trigger_id, revision),
    INDEX idx_schedule_scan (enabled, next_fire_time_ms)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE ast_occurrences (
    id CHAR(36) NOT NULL PRIMARY KEY,
    schedule_id CHAR(36) NOT NULL,
    fire_time_ms BIGINT NOT NULL,
    status VARCHAR(20) NOT NULL,
    created_at_ms BIGINT NOT NULL,
    UNIQUE KEY uq_occurrence_schedule_fire (schedule_id, fire_time_ms),
    CONSTRAINT chk_occurrence_status CHECK (status IN ('WAITING', 'CLAIMED', 'TRIGGERED')),
    FOREIGN KEY (schedule_id) REFERENCES ast_schedules(id),
    INDEX idx_occurrence_due (status, fire_time_ms)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

ALTER TABLE ast_runs ADD COLUMN occurrence_id CHAR(36) NULL;
ALTER TABLE ast_runs ADD UNIQUE KEY uq_run_occurrence (occurrence_id);
ALTER TABLE ast_runs ADD CONSTRAINT fk_run_occurrence FOREIGN KEY (occurrence_id) REFERENCES ast_occurrences(id);
