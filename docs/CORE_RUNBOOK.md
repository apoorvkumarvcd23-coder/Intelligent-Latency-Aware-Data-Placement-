# Placement core: reproducible safety and integration

## Reproducibility — XL04

Install the existing requirements-dev.txt in an isolated Python environment, then:

```powershell
python scripts/check_reproducibility.py --artifacts artifacts/reproducibility
```

Use a new directory. The checker starts eighteen fresh Python processes:
seeds7/17/29 × PYTHONHASHSEED1/7/123 × two input-order/global-RNG variants.
All six runs for one seed must produce exactly equal canonical event bytes,
phase hot sets, tied EMA/static-ML rankings and retained training-buffer rows.
Three seeds produce three retained JSONL trace files and a JSON report with
hashes, selected configuration, Python/NumPy versions and process variants.
No Kafka, Spark, Redis, HDFS, Docker, network or model training is needed.
Native evidence is [recorded separately](reproducibility-native-2026-12-06.json).

The replay inputs are dataset count/size, workload configuration, event count,
explicit start timestamp and run ID. Defaults are the existing core-demo profile,
144 events, start1700000000 and run ID core06-fixture-v1. Configure count1–4096,
start and run ID with `--count`, `--start`, `--run-id`. Canonical trace bytes
join `event_bytes` values with LF and **no final newline**. The seed17 default
hash is e4537409e61621a212b3e8b6585b3a6c5c3daa9a823f4a97628c39cdc52f9841,
matching the existing actual-service phase trace. Each service demo independently
reconstructs that trace and compares every payload before writing its report.
CI retains the new trace/report artifact plus both existing service artifacts.

A seed alone is insufficient for byte-identical event replay. The live generator
intentionally chooses wall time and a new run ID so restarts have distinct event
IDs; that behavior is unchanged. A different start/run ID changes timestamps/IDs
while retaining the seeded access pattern. Version changes may alter RNG output:
compare retained hashes and record the new environment rather than silently
updating an old trace's expected hash.

Equal finite prediction scores use ascending lexical dataset IDs. Static ML
ranking excludes NaN and infinities; this is not model inference. Training samples
are appended in ascending dataset-ID order within each observation window,
then the newest max_buffer rows are retained. Thus partial-window truncation
has deterministic ID preference; it is not fair sampling. Existing DecisionLoop
already supplied sorted features; the fix makes the model input API independent
of caller dictionary order and preserves inputs.

Native tests use no Spark model. The actual-service jobs still train MLlib and
verify real decisions, but do not prove identical floating-point coefficients,
predictions, execution times or I/O across hosts. Tiny three-seed traces and
exact tie checks are L04 evidence, not L05 persistence, L07 fair EMA/ML/LRU
benchmarking, durable checkpoints or full v1 acceptance. Native Docker is
unavailable on the verified host; service evidence is labelled Linux CI.

## Event isolation and replay — XL03

Event version1 retains its exact field set and 4096-byte parser limit; duplicate
JSON field names now reject instead of allowing the last value to win. Within
the process-local LRU, a remembered ID with equal normalized content is a
duplicate; changed content is invalid with reason `event_id_conflict`. Timestamp
integer/float spellings with equal values are equivalent. Conflicts do not
replace the first fingerprint. Capacity is an integer1-10000, default10000;
evicted IDs and all IDs after process restart can be accepted again.

`received_total = accepted_total + invalid_total + duplicates_total` counts
classifications, not durable side effects. Conflicts are a subset of invalid.
Evictions, remembered entries and diagnostic Redis failures have separate
counters. Diagnostics retain at most100 Redis records containing only a fixed
reason and SHA256 of the first4096 payload bytes (or `nonbytes` marker), never
raw events. This prefix hash is not a full-payload forensic record. Diagnostic
Redis errors increment a counter and allow classification to continue; failure
of actual processing or metrics publication still prevents offset commit.

The live consumer disables automatic commits. `processing.publish_and_commit`
completes a decision cycle, publishes its counters/metrics and then synchronously
commits Kafka's next offsets. Invalid and duplicate records can therefore make
progress with healthy records. Any cycle, metrics or commit failure propagates;
the process exits and closes the consumer with auto-commit disabled. A metrics
snapshot describes a commit attempt boundary, not proof the commit succeeded.

Replay is at least once while committed offsets remain valid within Kafka's
retention. Redis/cache/model effects and offset commits are not one transaction:
failure before commit or ambiguous commit acknowledgement can repeat effects.
Fresh live groups or expired offsets still use `auto_offset_reset=latest`;
this is not a promise to consume earlier retained history. Restart clears the
cache and in-memory dedup/history/predictor state. No durable app checkpoint or
exactly-once claim is made. A failed cycle is not retried within the same gate.

The existing real-service demo now runs a separate six-record topic through
valid/invalid/duplicate/conflicting/duplicate-field cases. An injected metrics
failure after a real Spark/Redis decision leaves no committed offset. Closing
and recreating the consumer and gate replays all six; successful processing then
commits next offset6. A third consumer receives none. The report records both
attempts, classification counts, first-cycle completion and committed progress.
This tests actual Kafka/Spark/Redis and consumer recreation; it is not an
OS-process crash, broker-outage or durable model/cache restore test. The original
six-cycle seeded phase replay and actual-HDFS stop/recovery gates still apply.
L08's fuller crash/shutdown and all December v1 gates remain open.

## Mirror recovery — XL02

The `auto` policy starts degraded until `revalidate()` completes, including on
process restart. A new empty mirror can activate reachable HDFS. When local
dataset files exist, their exact safe-ID inventory must match `.mirror.json`;
missing/empty metadata, duplicate JSON keys, unlisted payloads, absent registered
files, empty/oversized bytes and checksum mismatches prevent recovery. Unrelated
files and dot-prefixed atomic-write candidates are ignored and never uploaded.

Recovery first validates every managed mirror using one manifest snapshot,
without retaining the whole corpus in memory. Only then does it upload datasets
in sorted ID order and read each back with the 1 MiB + 1 byte limit. The client
switches to HDFS only after all comparisons succeed. Startup follows the same
path, so incomplete metadata cannot bypass the recovery gate. Strict `hdfs`
policy does not inspect or write the local mirror and never silently falls back.

If a remote upload or its verification fails, the backend remains degraded and
verified local bytes stay readable. Already attempted HDFS files may have changed;
this is not an atomic multi-file transaction. Retry uploads and verifies the
complete inventory again. There is one managed writer and no concurrent external
writer reconciliation or automatic repair of untrusted bytes.

On a failed inventory check, preserve the local files for investigation. Restore
known data/metadata from a separately verified copy, or move an investigated
uncommitted payload outside the managed mirror. Do not bless unknown bytes by
rebuilding the checksum manifest from them. Then retry `revalidate()` explicitly;
there is no background probe, automatic deletion or promotion of candidate files.

Run `python -m pytest tests/test_recovery.py -q` for 17 fault-injection cases.
The [native report](recovery-native-2026-11-26.json) separates these adapters from
real integration. The [live HDFS walkthrough](HDFS_INTEGRATION.md) checks actual
Hadoop stop/start, restart inventory denials and unchanged server-side canary
bytes when a later local mirror is corrupt. Its CI job must pass before counting
that integration as verified. Fair benchmarks and full December v1 remain open.

## Verified 12 November 2026 IST

[Clean-checkout CI](https://github.com/apoorvkumarvcd23-coder/Intelligent-Latency-Aware-Data-Placement-/actions/runs/43089970944)
passed on source `ea7669e7e63b9c550797595b19f11270fa272036`: 63 boundary tests,
compilation, both Compose configurations, actual Kafka/Spark MLlib/Redis replay,
and empty/populated Chromium dashboard checks. The [recorded JSON](core-demo-2026-11-12.json)
contains six cycles: 148 received, 144 accepted, three invalid and one duplicate.
The trace SHA-256 is `e4537409e61621a212b3e8b6585b3a6c5c3daa9a823f4a97628c39cdc52f9841`.

![Actual synthetic replay dashboard](core-demo-2026-11-12.png)

This screenshot comes from that CI browser, not a mockup. Cloud storage in this
run is explicitly simulated. HDFS policy failure injection is unit coverage;
actual HDFS integration, final core acceptance and a release tag remain pending.
These fixture scores and processing rates are not performance/generalization claims.

Python 3.10+ supports the unit suite without Spark, Kafka or Redis services:

```sh
python -m venv .venv
# Activate the environment, then:
python -m pip install -r requirements-dev.txt
python -m pytest -q
```

On Windows, if the system pytest temp directory is inaccessible, create
`artifacts/` and pass a fresh `--basetemp artifacts/check-<unique-name>`.
The symlink test may skip when Windows denies symlink creation; Linux CI runs it.

## Bounded actual-service replay

Docker Compose is required. This uses isolated Kafka, Redis, Java 17/PySpark
3.5.1 and the dashboard, with a disposable filesystem cloud. There is no exchange
data, model account, credential, employer code or external inference service.

```sh
python -c "from pathlib import Path; Path('artifacts').mkdir(exist_ok=True)"
docker compose -p placement-core -f compose.core-demo.yml build demo dashboard
docker compose -p placement-core -f compose.core-demo.yml up -d --wait kafka redis dashboard
docker compose -p placement-core -f compose.core-demo.yml run --rm demo
```

Open **http://127.0.0.1:8508**. Report: ignored `artifacts/placement-core.json`.
The replay uses eight one-KiB synthetic datasets, capacity two, seed 17, six
24-event cycles and three phases. It sends 144 valid requests, three malformed/
unsafe records and one exact duplicate through the real broker. The shared
live-engine event gate, Spark aggregation, MLlib training/prediction, placement,
Redis publisher and dashboard are exercised; no service/model adapter is mocked.
The report asserts 148 received = 144 accepted + 3 invalid + 1 duplicate, bounded
cache state, model readiness, changed placement and exact prior-prediction scores.

The clock is **historical event-time replay**, not a paced live workload or a
performance benchmark. The input trace hash is repeatable for the same config,
start time and run ID. Spark durations/floating-point coefficients are not claimed
byte-identical across machines. Kafka topic names are unique per run. The demo
explicitly resets only its own isolated Redis namespace; do not point it at a
personal Redis instance. Full-stack volumes/containers are separate from this demo.

Stop only this stack with:

```sh
docker compose -p placement-core -f compose.core-demo.yml down -v --remove-orphans
```

CI runs this clean-clone replay plus empty/populated browser checks. Its
`placement-core-evidence` artifact contains the actual JSON and PNG. The optional
browser script `--log-image` emits only the public-synthetic screenshot so an
agent can inspect that image through a text-only CI connector. No credentials or
private data are present in that page. A failed CI run is not completion evidence.

## Storage policy

- `simulated`: local dataset bytes plus a SHA-256 mirror manifest; no HDFS probe.
- `hdfs`: startup and operations require HDFS, with no local fallback dependency.
- `auto`: HDFS is preferred; only existing checksum-verified mirror bytes can be
  served during failure. Missing/corrupt bytes fail closed. Data written during
  fallback is uploaded and read back for verification before recovery switches
  to HDFS. Unexpected HDFS bytes do not overwrite an already verified mirror.

Auto mode assumes one application writer in its managed HDFS/mirror namespace.
It is not multi-writer synchronization. Mirror data/manifest use atomic file
replacement; a crash between replacements can leave a mismatch, which fails
closed. Broader crash/recovery drills are later gates. Initial legacy local files
without a manifest are not implicitly trusted. Use a fresh isolated demo store.
The deterministic seed verifies existing managed bytes and refuses a mismatch.

Dataset IDs must be canonical `ds_0001` style. Both storage and Redis boundaries
validate them. Local symlinks are rejected. Configuration rejects unknown keys,
bad enums, booleans-as-numbers, NaN/infinity and inconsistent budgets before opening
services. Total seed bytes are bounded to 256 MiB; edge bytes to 128 MiB.

## Event, cache and timing contracts

Version 1 events require event_id, dataset_id, finite timestamp, configured size
and nonnegative phase. Payloads are at most 4,096 bytes. The live consumer accepts
at most three rolling windows of age and five seconds of forward clock skew.
Invalid records persist only a reason and payload digest in a 100-record Redis
list. The per-process event-ID cache retains 10,000 IDs. Duplicates outside that
bound or after process restart may be observed again; there is no exactly-once claim.

Redis Lua updates dataset membership and bytes atomically and refuses new members
at capacity. Placement prefetches all source bytes before evicting old members, so
a failed source read leaves the old set intact. Reconciliation as a whole is not
a distributed transaction; one engine owns the namespace. Restart currently clears
its edge namespace and Kafka still uses auto-commit. Durable checkpoint/replay
semantics remain a later task. Clients and Spark are closed on normal interruption.

Every miss reads current cloud bytes; size-cache timing is not reused. The
dashboard separates measured Redis/cloud I/O from configured tier/WAN latency.
The combined number is a model plus measurement, not measured WAN latency. There
is no artificial WAN sleep. Throughput/bandwidth rates are normalized by decision
processing duration, not a distributed load benchmark. ML warm-up scores are
absent. Previous-cycle hot sets are scored on subsequent accepted events; rolling
feature/label windows overlap, so no held-out generalization claim follows.

## Remaining acceptance

The [CORE09 real HDFS/full-stack walkthrough](HDFS_INTEGRATION.md) now passes
with separate actual outage/recovery evidence. This earlier CORE06 profile and
its recorded report remain simulated storage.
Fair multi-seed/LRU benchmarks, persisted models, broader replay/recovery and full
v1 gates follow in December. Final core acceptance is still 17 November, with
no tag before its clean-clone/evidence audit. Local Docker failure must be repaired
for local container demos; clean Linux CI evidence does not claim that host repair.

## Configuration preflight — XL01

Validate configuration before starting containers. From the repository root,
install the existing pinned PyYAML dependency and run:

```sh
python -m pip install PyYAML==6.0.1
python -m common.check_config --config config/config.yaml
python -m common.check_config --config config/core-demo.yaml
python -m common.check_config --config config/core-hdfs.yaml
```

No Kafka, Spark, Redis, HDFS, NumPy, Streamlit or Docker installation/service is
needed for this preflight. Success prints JSON with the backend policy,
predictor, dataset/cache counts and synthetic payload sizes. It explicitly says
`connectivity: not checked`; sizes exclude metadata/runtime overhead and do not
prove available disk or memory. Failure exits 2 with no partial success JSON.

All three services and the CLI use the same loader. Selection order is explicit
`--config` (service callers use `load_config(path)`), then `PLACEMENT_CONFIG`,
then `/app/config/config.yaml` if present, otherwise repository
`config/config.yaml`. A selected unreadable/empty path fails; it never falls
back to a different file. Errors identify the validation rule without echoing
YAML source, credentials or file contents.

Files must be UTF-8 YAML mappings of at most 65,536 bytes with exactly the
supported sections/settings. Mapping keys must be unique at every level,
including keys introduced by YAML merges: an explicit override of a merged key
is rejected. Custom Python tags and malformed YAML fail. Numeric values must
be finite and within the declared bounds; booleans are not numeric settings.
The shared cross-field contract enforces `top_k <= capacity <= dataset count`,
hot-set size, decision interval/window, 256 MiB synthetic payload and 128 MiB
edge payload limits. HDFS endpoints remain credential-free HTTP; supplied
ports must be integers from 1 through 65,535.

Run only the isolated configuration suite in a fresh environment:

```sh
python -m venv .venv
.venv/bin/pip install pytest==8.4.1 PyYAML==6.0.1
.venv/bin/python -m pytest tests/test_config.py -q
```

On Windows use `.venv/Scripts/python.exe` and
`.venv/Scripts/pip.exe`. This suite blocks runtime imports while checking
the actual repository service loaders and runs actual preflight CLI processes
against the three profiles. CI performs this minimal-environment check before
installing the broader unit dependencies, then retains the existing full
real-service integration gates. Configuration validation alone does not prove
backend reachability or replace those gates.
