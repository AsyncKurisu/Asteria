ALTER TABLE ast_tasks
    ADD COLUMN target_worker_id VARCHAR(128) NULL,
    ADD CONSTRAINT uq_task_job_target_worker UNIQUE (job_id, target_worker_id),
    ADD INDEX idx_task_target_worker (target_worker_id);
