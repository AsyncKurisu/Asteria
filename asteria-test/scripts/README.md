# Broker HA evidence collection

Run from the Asteria project root using Python's standard library. First run the real
MySQL/Netty/multi-JVM HA E2E matrix with an explicit `asteria.ha.runId`. Then collect
that same invocation:

```bash
python -B asteria-test/scripts/collect-broker-ha.py <current-run-id>
python -B asteria-test/scripts/test_collect_broker_ha.py <validated-run-id>
```

The collector reads `asteria-test/target/phase4-ha/<current-run-id>`. It invalidates
that invocation's previous `summary.json` before validation. A validation failure
raises the original error and leaves no PASS summary; raw/report files are retained.
Required foreign-expiry metrics must match the recorded raw Bucket grant. These are
database statement timestamps visible after commit, not exact commit timestamps.
Short pause, planned handoff and same-Broker MySQL recovery retain their legitimate
N/A semantics.

The contract runner requires an already validated ten-label, nine-physical-proof,
six-BROKER_FENCED-operation matrix. It copies only scenario report/raw JSON into a
fresh temporary directory for each case. It verifies legitimate N/A, required
metrics, raw grant consistency, stale/failed/incomplete/malformed evidence, duplicate
or missing labels, and failed API/CLI recollection after PASS. It hashes the source
JSON to ensure the original evidence is preserved. Its mutations are synthetic
post-E2E validator tests; it does not inject faults or access databases or Java
processes. An optional second argument selects the artifact root for archived runs:

```bash
python -B asteria-test/scripts/test_collect_broker_ha.py <validated-run-id> <artifact-root>
```

Neither public script depends on `.cache` files. `-B` avoids Python bytecode output.
Keep the E2E run and physical proof counts separate from synthetic contract counts.
