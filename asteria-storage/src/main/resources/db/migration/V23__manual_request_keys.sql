-- Binary comparison is intentional. Requests are retained for the lifetime of the Run.
CREATE TABLE ast_manual_requests (
    request_key VARBINARY(128) NOT NULL PRIMARY KEY,
    run_id CHAR(36) NOT NULL UNIQUE,
    CONSTRAINT fk_manual_request_run FOREIGN KEY (run_id) REFERENCES ast_runs(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
