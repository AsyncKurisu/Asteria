"""Synthetic collector contracts over copies of an explicitly validated E2E run.

Run from the project root: python -B asteria-test/scripts/test_collect_broker_ha.py <run-id>
No faults, database calls or Java processes are executed by these contracts.
"""
import hashlib
import json
import runpy
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


COLLECTOR = Path(__file__).with_name("collect-broker-ha.py").resolve()
API = runpy.run_path(str(COLLECTOR))
LABELS = API["LABELS"]
FOREIGN_EXPIRY = {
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


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def fingerprints(directory):
    return {
        str(path.relative_to(directory)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in directory.rglob("*.json")
    }


def scenario(directory, label):
    paths = list(directory.glob(f"*/{label}.json"))
    check(len(paths) == 1, f"Expected one input for {label}: {paths}")
    return paths[0]


def edit(path, mutate):
    row = json.loads(path.read_text(encoding="utf-8"))
    mutate(row)
    path.write_text(json.dumps(row), encoding="utf-8")


def copy_inputs(source, destination):
    destination.mkdir(parents=True)
    for source_directory in source.iterdir():
        if not source_directory.is_dir():
            continue
        reports = [path for path in source_directory.glob("*.json") if path.stem in LABELS]
        if reports:
            target = destination / source_directory.name
            target.mkdir()
            for path in reports + [source_directory / "raw.json"]:
                shutil.copyfile(path, target / path.name)


def require_counts(summary, fenced_operations=6):
    check(summary["outcome"] == "PASS", "Baseline must pass")
    check(summary["scenarioLabelCount"] == 10, "Baseline must contain ten labels")
    check(summary["independentFaultProofCount"] == 9, "Baseline must contain nine physical proofs")
    check(summary["uniqueBrokerFencedOperations"] == fenced_operations,
          f"Expected {fenced_operations} fenced operations")


def run_contracts(run_id, source_root):
    source = source_root / run_id
    check(source.is_dir(), f"No validated invocation: {source}")
    original = fingerprints(source)
    results = []

    def case(name, mutation=None, cli=False, positive=False, fenced_operations=6):
        with tempfile.TemporaryDirectory(prefix="asteria-ha-collector-") as temporary:
            work = Path(temporary)
            root = work / "asteria-test" / "target" / "phase4-ha"
            directory = root / run_id
            copy_inputs(source, directory)
            other = root / "unrelated-run"
            other.mkdir()
            sentinel = other / "summary.json"
            sentinel.write_text('{"outcome":"PASS","sentinel":true}', encoding="utf-8")
            sentinel_bytes = sentinel.read_bytes()
            try:
                require_counts(API["collect"](run_id, root))
                if mutation:
                    mutation(directory)
                inputs = {key: value for key, value in fingerprints(directory).items() if key != "summary.json"}
                failure = None
                if cli:
                    process = subprocess.run(
                        [sys.executable, "-B", str(COLLECTOR), run_id], cwd=work,
                        capture_output=True, text=True, check=False,
                    )
                    if process.returncode:
                        failure = process.stderr.strip()
                else:
                    try:
                        summary = API["collect"](run_id, root)
                        if positive:
                            require_counts(summary, fenced_operations)
                    except Exception as error:
                        failure = f"{type(error).__name__}: {error}"
                if positive:
                    check(failure is None, f"Positive collection failed: {failure}")
                else:
                    check(failure is not None, "Invalid evidence was accepted")
                    summary_path = directory / "summary.json"
                    if summary_path.exists():
                        current = json.loads(summary_path.read_text(encoding="utf-8"))
                        check(current.get("outcome") == "FAIL" and current.get("runId") == run_id,
                              "Failed recollection retained authoritative old PASS")
                check(inputs == {key: value for key, value in fingerprints(directory).items() if key != "summary.json"},
                      "Collection changed raw/report input")
                check(sentinel.read_bytes() == sentinel_bytes, "Collection changed another invocation")
                results.append({"name": name, "outcome": "PASS", "rejection": failure})
            except Exception as error:
                results.append({"name": name, "outcome": "FAIL", "error": str(error)})

    def mutate_report(label, field, value):
        return lambda directory: edit(scenario(directory, label), lambda row: row.__setitem__(field, value))

    case("baseline-api-legitimate-na", positive=True)
    case("baseline-cli-legitimate-na", positive=True, cli=True)
    for label in sorted(FOREIGN_EXPIRY):
        for field, key in (("bucket_lease_expire_time", "databaseStatementMillis"),
                           ("bucket_takeover_latency", "valueMillis")):
            case(f"required-{label}-{field}", mutate_report(label, field, {key: None, "reason": "Synthetic missing required measurement"}))
    case("stale-run", mutate_report("kill", "runId", "another-invocation"))
    case("failed-outcome", mutate_report("kill", "outcome", "FAIL"))
    case("missing-field", lambda directory: edit(scenario(directory, "kill"), lambda row: row.pop("bucket_takeover_latency")))
    case("negative-duration", mutate_report("kill", "bucket_takeover_latency", {"valueMillis": -1, "reason": None}))
    case("na-without-reason", mutate_report("pause-short", "bucket_takeover_latency", {"valueMillis": None, "reason": ""}))
    case("incomplete-na", mutate_report("pause-short", "bucket_takeover_latency", {"valueMillis": None}))
    case("metric-expiry-disagrees-with-raw", mutate_report("kill", "bucket_lease_expire_time", {"databaseStatementMillis": 1, "reason": None}))
    case("metric-duration-disagrees-with-raw", mutate_report("kill", "bucket_takeover_latency", {"valueMillis": 1, "reason": None}))

    def duplicate(directory):
        path = scenario(directory, "kill")
        destination = directory / "duplicate-schema"
        destination.mkdir()
        shutil.copyfile(path, destination / path.name)
        edit(destination / path.name, lambda row: row.__setitem__("schema", destination.name))
        shutil.copyfile(path.with_name("raw.json"), destination / "raw.json")

    case("duplicate-label", duplicate)
    case("missing-label", lambda directory: scenario(directory, "kill").unlink())
    for cli in (False, True):
        mode = "cli" if cli else "api"
        case(f"failed-recollection-{mode}", mutate_report("kill", "outcome", "FAIL"), cli=cli)
        case(f"corrupt-report-{mode}", lambda directory: scenario(directory, "kill").write_text("{broken", encoding="utf-8"), cli=cli)
        case(f"corrupt-raw-{mode}", lambda directory: scenario(directory, "kill").with_name("raw.json").write_text("{broken", encoding="utf-8"), cli=cli)
        case(f"missing-field-{mode}", lambda directory: edit(scenario(directory, "kill"), lambda row: row.pop("broker_failure_time")), cli=cli)

    def mutate_rejections(directory, label, mutation):
        raw_path = scenario(directory, label).with_name("raw.json")
        edit(raw_path, lambda raw: mutation(raw["rejections"]))
        raw = json.loads(raw_path.read_text(encoding="utf-8"))
        fenced = sum(reply.get("disposition") == "REJECTED" and reply.get("rejectionCode") == "BROKER_FENCED"
                     for reply in raw["rejections"].values())
        # A shared proof's reports must still agree with raw counts after mutation.
        for report in raw_path.parent.glob("*.json"):
            if report.stem in LABELS:
                edit(report, lambda row: row.__setitem__("stale_broker_write_rejected_count", fenced))

    def remove_probes(directory, label, operations):
        def mutate(replies):
            for operation in operations:
                replies.pop(operation)
        mutate_rejections(directory, label, mutate)

    def change_reply(directory, label, operation, change):
        def mutate(replies):
            reply = replies[operation]
            if change == "missing-disposition":
                reply.pop("disposition")
            elif change == "wrong-code":
                reply["rejectionCode"] = "SYNTHETIC_WRONG_CODE"
            else:
                reply["disposition"] = change
        mutate_rejections(directory, label, mutate)

    for label, operations in sorted(REQUIRED_BROKER_PROBES.items()):
        for operation in sorted(operations):
            case(f"missing-broker-probe-{label}-{operation}",
                 lambda directory, label=label, operation=operation: remove_probes(directory, label, {operation}))
            for change in ("APPLIED", "DUPLICATE", "missing-disposition", "wrong-code"):
                case(f"invalid-broker-probe-{label}-{operation}-{change}",
                     lambda directory, label=label, operation=operation, change=change:
                     change_reply(directory, label, operation, change))
        case(f"all-broker-probes-missing-{label}",
             lambda directory, label=label, operations=operations: remove_probes(directory, label, operations))

    def remove_all_broker_probes(directory):
        # Process the shared long-pause proof once, using its raw operation identity.
        for label, operations in REQUIRED_BROKER_PROBES.items():
            if label != "automatic-rebalance-failover":
                remove_probes(directory, label, operations)

    case("all-required-broker-probes-missing", remove_all_broker_probes)
    for operation in sorted(REQUIRED_ATTEMPT_PROBES):
        case(f"missing-attempt-probe-{operation}",
             lambda directory, operation=operation: remove_probes(directory, "broker-db-partition", {operation}))
        for change in ("APPLIED", "DUPLICATE", "missing-disposition", "wrong-code"):
            case(f"invalid-attempt-probe-{operation}-{change}",
                 lambda directory, operation=operation, change=change:
                 change_reply(directory, "broker-db-partition", operation, change))

    def split_shared_proof(directory):
        report = scenario(directory, "automatic-rebalance-failover")
        destination = directory / "synthetic-split-proof"
        destination.mkdir()
        shutil.move(str(report), destination / report.name)
        edit(destination / report.name, lambda row: row.__setitem__("schema", destination.name))
        shutil.copyfile(report.with_name("raw.json"), destination / "raw.json")
        edit(destination / "raw.json", lambda raw: raw["context"].__setitem__("schema", destination.name))

    def merge_independent_proofs(directory):
        report = scenario(directory, "pause-short")
        source_directory = report.parent
        destination = scenario(directory, "kill").parent
        shutil.move(str(report), destination / report.name)
        edit(destination / report.name, lambda row: row.__setitem__("schema", destination.name))
        edit(destination / "raw.json", lambda raw: raw["context"]["scenarios"].append("pause-short"))
        (source_directory / "raw.json").unlink()
        source_directory.rmdir()

    def wrong_shared_pair_with_nine_proofs(directory):
        split_shared_proof(directory)
        merge_independent_proofs(directory)

    case("split-required-shared-proof", split_shared_proof)
    case("merge-independent-proofs", merge_independent_proofs)
    case("wrong-shared-pair-still-nine-proofs", wrong_shared_pair_with_nine_proofs)

    def additional_valid_operation(directory):
        mutate_rejections(directory, "kill", lambda replies: replies.__setitem__(
            "synthetic-additional-operation", {"disposition": "REJECTED", "rejectionCode": "BROKER_FENCED"}))

    case("additional-valid-broker-operation", additional_valid_operation, positive=True, fenced_operations=7)
    check(fingerprints(source) == original, "Contracts changed original validated input")
    return results


if __name__ == "__main__":
    check(len(sys.argv) in (2, 3),
          "Usage: python -B asteria-test/scripts/test_collect_broker_ha.py <validated-run-id> [artifact-root]")
    run = sys.argv[1]
    check(run and Path(run).name == run, "An explicit single invocation ID is required")
    results = run_contracts(run, Path(sys.argv[2]) if len(sys.argv) == 3 else Path("asteria-test/target/phase4-ha"))
    failed = sum(result["outcome"] == "FAIL" for result in results)
    print(json.dumps({"runId": run, "testType": "synthetic post-E2E collector contracts; no physical faults",
                      "contracts": len(results), "failed": failed, "results": results}, indent=2))
    sys.exit(1 if failed else 0)
