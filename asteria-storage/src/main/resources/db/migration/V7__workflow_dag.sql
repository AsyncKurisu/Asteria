CREATE TABLE ast_workflows (
    id CHAR(36) NOT NULL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    description TEXT NULL,
    draft JSON NULL,
    published_revision INT NULL,
    created_at_ms BIGINT NOT NULL,
    updated_at_ms BIGINT NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE ast_workflow_revisions (
    workflow_id CHAR(36) NOT NULL,
    revision INT NOT NULL,
    configuration JSON NOT NULL,
    published_at_ms BIGINT NOT NULL,
    PRIMARY KEY (workflow_id, revision),
    FOREIGN KEY (workflow_id) REFERENCES ast_workflows(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

ALTER TABLE ast_runs
    ADD COLUMN workflow_id CHAR(36) NULL,
    ADD COLUMN workflow_revision INT NULL,
    ADD CONSTRAINT chk_run_workflow_revision CHECK (
        (workflow_id IS NULL AND workflow_revision IS NULL)
        OR (workflow_id IS NOT NULL AND workflow_revision IS NOT NULL)
    ),
    ADD CONSTRAINT fk_run_workflow_revision FOREIGN KEY (workflow_id, workflow_revision)
        REFERENCES ast_workflow_revisions(workflow_id, revision);

ALTER TABLE ast_jobs
    ADD COLUMN node_key VARCHAR(128) NULL,
    ADD COLUMN node_type VARCHAR(16) NULL,
    ADD COLUMN configuration JSON NULL,
    ADD CONSTRAINT uq_job_run_node UNIQUE (run_id, node_key),
    ADD CONSTRAINT chk_job_node_type CHECK (
        node_type IS NULL OR node_type IN ('START', 'EXECUTOR', 'END')
    );
