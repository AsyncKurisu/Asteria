ALTER TABLE ast_tasks
    ADD COLUMN retry_count INT NOT NULL DEFAULT 0,
    ADD COLUMN next_retry_at_ms BIGINT NULL,
    ADD COLUMN timeout_at_ms BIGINT NULL,
    ADD COLUMN cancel_requested_at_ms BIGINT NULL,
    ADD CONSTRAINT chk_task_retry_count CHECK (retry_count >= 0),
    ADD INDEX idx_task_retry_due (status, next_retry_at_ms),
    ADD INDEX idx_task_timeout_due (status, timeout_at_ms),
    ADD INDEX idx_task_cancel_due (status, cancel_requested_at_ms);
