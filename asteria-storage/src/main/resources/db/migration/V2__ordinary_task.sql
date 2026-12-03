CREATE TABLE ast_triggers (
    id CHAR(36) NOT NULL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    draft JSON NULL,
    published_revision INT NULL,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    created_at_ms BIGINT NOT NULL,
    updated_at_ms BIGINT NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE ast_trigger_revisions (
    trigger_id CHAR(36) NOT NULL,
    revision INT NOT NULL,
    configuration JSON NOT NULL,
    published_at_ms BIGINT NOT NULL,
    PRIMARY KEY (trigger_id, revision),
    FOREIGN KEY (trigger_id) REFERENCES ast_triggers(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE ast_runs (
    id CHAR(36) NOT NULL PRIMARY KEY,
    trigger_id CHAR(36) NOT NULL,
    revision INT NOT NULL,
    status VARCHAR(20) NOT NULL,
    created_at_ms BIGINT NOT NULL,
    finished_at_ms BIGINT NULL,
    FOREIGN KEY (trigger_id, revision) REFERENCES ast_trigger_revisions(trigger_id, revision),
    INDEX idx_run_trigger (trigger_id, created_at_ms)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE ast_jobs (
    id CHAR(36) NOT NULL PRIMARY KEY,
    run_id CHAR(36) NOT NULL,
    status VARCHAR(20) NOT NULL,
    result JSON NULL,
    error_message TEXT NULL,
    FOREIGN KEY (run_id) REFERENCES ast_runs(id),
    INDEX idx_job_run (run_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE ast_tasks (
    id CHAR(36) NOT NULL PRIMARY KEY,
    job_id CHAR(36) NOT NULL,
    worker_id VARCHAR(128) NULL,
    status VARCHAR(20) NOT NULL,
    result JSON NULL,
    error_message TEXT NULL,
    error_stack_trace MEDIUMTEXT NULL,
    created_at_ms BIGINT NOT NULL,
    started_at_ms BIGINT NULL,
    finished_at_ms BIGINT NULL,
    FOREIGN KEY (job_id) REFERENCES ast_jobs(id),
    INDEX idx_task_job (job_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
