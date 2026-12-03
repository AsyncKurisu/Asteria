"""Collect one explicitly named invocation; no historic or Phase3 fallback is permitted."""
import json
import sys
from pathlib import Path

LABELS = {
    "kill", "restart", "pause-long", "pause-short", "broker-db-partition", "mysql-outage",
    "concurrent-failover", "coordinator-crash", "manual-rebalance-failover", "automatic-rebalance-failover",
}
FOREIGN_EXPIRY_LABELS = {
    "kill", "restart", "pause-long", "broker-db-partition", "concurrent-failover",
    "manual-rebalance-failover", "automatic-rebalance-failover",
}
REQUIRED_BROKER_PROBES = {
    "broker-db-partition": {"captured-old-scope"},
    "restart": {"old-scope-new-A", "old-scope-current-B"},
    "mysql-outage": {"old-session-after-SQL-return", "old-scope-new-session"},
    "pause-long": {"captured-old-source-scope"},
    "automatic-rebalance-failover": {"captured-old-source-scope"},
}
REQUIRED_ATTEMPT_PROBES = {
    "current-attempt-old-token-renewal", "current-attempt-old-token-success",
    "old-attempt-renewal", "old-attempt-success",
}
SHARED_PROOF_LABELS = {"pause-long", "automatic-rebalance-failover"}
TIMESTAMPS = (
    "bucket_lease_expire_time", "new_owner_acquired_time", "scheduler_resumed_time",
    "first_recovered_execution_time",
)
DURATIONS = (
    "failover_latency", "bucket_takeover_latency", "recovery_resume_latency", "rebalance_duration",
)


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def nullable_metric(metric, key, context):
    require(isinstance(metric, dict) and key in metric and "reason" in metric, f"Missing explicit field: {context}")
    value = metric[key]
    if value is None:
        require(isinstance(metric["reason"], str) and metric["reason"].strip(), f"N/A without reason: {context}")
    else:
        require(isinstance(value, int) and value >= 0 and metric["reason"] is None, f"Invalid metric: {context}")


def require_rejections(replies, operations, code, context):
    for operation in sorted(operations):
        reply = replies.get(operation)
        require(isinstance(reply, dict), f"Missing required {code} operation {operation}: {context}")
        require(reply.get("disposition") == "REJECTED" and reply.get("rejectionCode") == code,
                f"Required operation {operation} must be REJECTED/{code}: {context}")


def collect(run_id, root=None):
    require(run_id and run_id not in {".", ".."} and Path(run_id).name == run_id, "An explicit single current invocation ID is required")
    root = root or Path("asteria-test/target/phase4-ha")
    directory = root / run_id
    require(directory.is_dir(), f"No current-invocation artifacts: {directory}")
    # Validation can fail on any report/raw field, including malformed JSON.
    # Invalidate only this invocation's previous result before reading evidence.
    (directory / "summary.json").unlink(missing_ok=True)
    records = {}
    proofs = {}
    for schema_directory in directory.iterdir():
        if not schema_directory.is_dir():
            continue
        for path in schema_directory.glob("*.json"):
            if path.stem not in LABELS:
                continue
            row = json.loads(path.read_text(encoding="utf-8"))
            label = row.get("scenario")
            require(row.get("runId") == run_id and row.get("outcome") == "PASS", f"Stale or failed record: {path}")
            require(label == path.stem and label not in records, f"Duplicate/mismatched scenario: {path}")
            require(row.get("schema") == schema_directory.name, f"Mismatched schema: {path}")
            require(row.get("testName") and row.get("clockSemantics") and row.get("configuration") and row.get("topology"), f"Missing context: {path}")
            fault = row["broker_failure_time"]
            require(fault["endNanos"] >= fault["beginNanos"] and fault["beginUtc"] and fault["endUtc"], f"Missing acknowledged fault interval: {path}")
            for field in ("databaseBefore", "databaseAfter"):
                nullable_metric(fault[field], "statementTimeMillis", f"{path}:{field}")
                require(fault[field]["observerAfterNanos"] >= fault[field]["observerBeforeNanos"], "Reversed DB sample bound")
                if fault[field]["statementTimeMillis"] is None:
                    require(label == "mysql-outage", f"Unexpected unavailable database sample: {path}")
            for field in TIMESTAMPS:
                nullable_metric(row[field], "databaseStatementMillis", f"{path}:{field}")
            for field in DURATIONS:
                nullable_metric(row[field], "valueMillis", f"{path}:{field}")
            if label in FOREIGN_EXPIRY_LABELS:
                require(row["bucket_lease_expire_time"]["databaseStatementMillis"] is not None, f"Missing required foreign expiry: {path}")
                require(row["bucket_takeover_latency"]["valueMillis"] is not None, f"Missing required expiry takeover duration: {path}")
            if label != "pause-short":
                require(row["new_owner_acquired_time"]["databaseStatementMillis"] is not None, f"Missing new grant: {path}")
            if label not in {"pause-short", "coordinator-crash"}:
                require(row["scheduler_resumed_time"]["databaseStatementMillis"] is not None, f"Missing ACTIVE: {path}")
                require(row["failover_latency"]["valueMillis"] is not None, f"Missing visibility duration: {path}")
            if label in {"pause-short", "coordinator-crash"}:
                require(row["failover_latency"]["valueMillis"] is None, f"A non-failover was mislabeled as a failover duration: {path}")
                require(row["bucket_takeover_latency"]["valueMillis"] is None, f"A non-takeover was mislabeled as expiry recovery: {path}")
            if label in {"pause-long", "automatic-rebalance-failover"}:
                condition = row["faultConditions"]["verifiedSourceQuiescenceWhileSuspended"]
                require(condition["instrumentationVerified"] == 1 and condition["probeTransactions"] == 1 and condition["probeRecordLocks"] > 0, "Source instrumentation lacks positive proofs")
                require(condition["connections"] > 0 and condition["commands"] == condition["transactions"] == condition["locks"] == 0, "Long pause retained source database work")
            if label in {"restart", "broker-db-partition", "mysql-outage"}:
                require(row["first_recovered_execution_time"]["databaseStatementMillis"] is not None, f"Missing recovered dispatch: {path}")
                require(row["recovery_resume_latency"]["valueMillis"] is not None, f"Missing actual recovery duration: {path}")
                require(row["recoveryVisibilityObservedNanos"] is not None, f"Missing recovered Attempt observation: {path}")
            if label in {"coordinator-crash", "manual-rebalance-failover", "automatic-rebalance-failover", "pause-long"}:
                require(row["rebalance_duration"]["valueMillis"] is not None, f"Missing matching persisted transfer: {path}")
            raw_path = schema_directory / "raw.json"
            raw = json.loads(raw_path.read_text(encoding="utf-8"))
            require(raw["context"]["runId"] == run_id and raw["context"]["schema"] == row["schema"], f"Stale raw events: {raw_path}")
            require(label in raw["context"]["scenarios"], "Raw proof does not name its scenario")
            if label in FOREIGN_EXPIRY_LABELS:
                claim = row["claimEvent"]
                require(claim in raw["test_ha_bucket_events"] and claim["bucket_id"] == row["bucketId"], f"Foreign grant does not match raw evidence: {path}")
                require(claim["new_state"] == "RECOVERING" and claim["old_owner"] != claim["new_owner"] and claim["new_epoch"] == claim["old_epoch"] + 1, f"Missing foreign expiry grant: {path}")
                require(row["bucket_lease_expire_time"]["databaseStatementMillis"] == claim["old_expire_at_ms"], f"Expiry differs from final old grant: {path}")
                require(row["new_owner_acquired_time"]["databaseStatementMillis"] == claim["statement_at_ms"], f"Acquisition differs from raw grant: {path}")
                require(row["bucket_takeover_latency"]["valueMillis"] == claim["statement_at_ms"] - claim["old_expire_at_ms"], f"Takeover duration differs from raw grant: {path}")
            require(not raw["test_ha_terminal_events"], "Terminal-state rollback detected")
            buckets = raw["ast_buckets"]
            require(len(buckets) == 64 and len({bucket["id"] for bucket in buckets}) == 64, "Current owner mapping is not 64 unique Bucket rows")
            claim_keys = set()
            for event in raw["test_ha_bucket_events"]:
                require(event["new_epoch"] >= event["old_epoch"], f"Epoch rollback: {event}")
                if event["new_epoch"] > event["old_epoch"]:
                    require(event["new_epoch"] == event["old_epoch"] + 1, f"Nonconsecutive grant: {event}")
                    key = tuple(event[field] for field in ("bucket_id", "old_owner", "old_instance", "old_epoch"))
                    require(key not in claim_keys, f"Duplicate grant transition: {event}")
                    claim_keys.add(key)
                    if event["new_state"] == "RECOVERING" and event["old_owner"] != event["new_owner"]:
                        require(event["statement_at_ms"] >= event["old_expire_at_ms"], f"Early foreign takeover: {event}")
            fenced = sum(reply.get("disposition") == "REJECTED" and reply.get("rejectionCode") == "BROKER_FENCED" for reply in raw["rejections"].values())
            require(row["stale_broker_write_rejected_count"] == fenced, "Broker fencing count does not match explicit operation IDs")
            require_rejections(raw["rejections"], REQUIRED_BROKER_PROBES.get(label, set()), "BROKER_FENCED", path)
            if label == "broker-db-partition":
                require_rejections(raw["rejections"], REQUIRED_ATTEMPT_PROBES, "STALE_ATTEMPT", path)
            records[label] = {**row, "artifact": str(path), "rawArtifact": str(raw_path)}
            proofs[row["schema"]] = raw
    require(records.keys() == LABELS, f"Expected ten labels; missing={LABELS - records.keys()}, extra={records.keys() - LABELS}")
    expected_groups = {frozenset(SHARED_PROOF_LABELS)} | {frozenset({label}) for label in LABELS - SHARED_PROOF_LABELS}
    actual_groups = {
        frozenset(label for label, record in records.items() if record["schema"] == schema)
        for schema in proofs
    }
    require(actual_groups == expected_groups,
            "Expected nine independent schema proofs: only pause-long/automatic-rebalance-failover may share a proof")
    summary = {
        "runId": run_id, "outcome": "PASS", "scenarioLabelCount": len(records), "independentFaultProofCount": len(proofs),
        "aggregationSemantics": "Shared pause-long/automatic-rebalance labels reference one physical fault proof. Counts deduplicate by schema and operation/event identity, never sum per-label counts.",
        "uniqueBrokerFencedOperations": sum(sum(reply.get("disposition") == "REJECTED" and reply.get("rejectionCode") == "BROKER_FENCED" for reply in proof["rejections"].values()) for proof in proofs.values()),
        "scenarios": [records[label] for label in sorted(records)],
    }
    (directory / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    return summary


if __name__ == "__main__":
    require(len(sys.argv) == 2, "Usage: python asteria-test/scripts/collect-broker-ha.py <current-run-id>")
    result = collect(sys.argv[1])
    print(json.dumps({key: value for key, value in result.items() if key != "scenarios"}, indent=2))
