CREATE TABLE ast_applications (
    id CHAR(36) NOT NULL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    CONSTRAINT uq_application_name UNIQUE (name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE ast_workers (
    worker_id VARCHAR(128) NOT NULL PRIMARY KEY,
    app_id CHAR(36) NOT NULL,
    host VARCHAR(255) NOT NULL,
    port INT NOT NULL,
    executors JSON NOT NULL,
    tags JSON NOT NULL,
    max_concurrency INT NOT NULL,
    queue_capacity INT NOT NULL,
    CONSTRAINT fk_worker_application FOREIGN KEY (app_id) REFERENCES ast_applications(id),
    CONSTRAINT ck_worker_capacity CHECK (max_concurrency > 0 AND queue_capacity >= 0),
    CONSTRAINT ck_worker_port CHECK (port BETWEEN 0 AND 65535)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE ast_worker_presence (
    broker_id VARCHAR(128) NOT NULL,
    worker_id VARCHAR(128) NOT NULL,
    online BOOLEAN NOT NULL,
    active_count INT NOT NULL,
    queued_count INT NOT NULL,
    available_slots INT NOT NULL,
    received_at_ms BIGINT NOT NULL,
    PRIMARY KEY (broker_id, worker_id),
    CONSTRAINT fk_presence_worker FOREIGN KEY (worker_id) REFERENCES ast_workers(worker_id),
    CONSTRAINT ck_presence_capacity CHECK (active_count >= 0 AND queued_count >= 0 AND available_slots >= 0),
    INDEX ix_presence_online (broker_id, online, received_at_ms)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
