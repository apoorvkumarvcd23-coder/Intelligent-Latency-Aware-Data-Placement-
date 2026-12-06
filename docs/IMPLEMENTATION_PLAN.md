# Intelligent Latency-Aware Data Placement — December 2026 plan

## Immediate core milestone — 17 November 2026

The existing application becomes a resume-ready core within the next ten days:
validated configuration/events, safe dataset paths, strict HDFS versus explicit
fallback, a seeded phase-change workload, tests and an actual Kafka/Spark/Redis
integration demonstration. Core work is 12 November, integration evidence on
15 November and final acceptance on 17 November. Preserve honest modelled-WAN
labels and inspect tracked runtime configuration privately. Multi-seed/LRU
benchmarking, model persistence and replay/shutdown hardening follow afterwards
through December; no measured improvement is claimed before the experiment.

## Source-grounded starting point

### XL04 fixed-input replay and deterministic buffer order - 6 December 2026

L04 now has an executable fresh-process check and retained canonical wire traces.
Three seeds are each checked across three Python hash seeds and two input/global
RNG variants. Tied EMA/static ML scores keep lexical dataset-ID ordering.
The model input buffer sorts dataset IDs before truncating a partial window;
permuted input previously retained different samples. Native checks do not train
Spark; actual Kafka/Spark/Redis service jobs independently match the same seed17
wire bytes. See [explicit replay inputs](CORE_RUNBOOK.md#reproducibility--xl04).
Model persistence, numerical learned-model reproducibility and fair benchmarks
remain L05/L07/full December gates.

### XL03 event isolation and replay accounting - 2 December 2026

L03 rejects duplicate JSON fields and conflicting content for a remembered event
ID, records metadata-only bounded diagnostics and counts diagnostic Redis errors.
Live polling now disables auto-commit and uses the shared decision -> metrics ->
synchronous Kafka commit boundary. Seventeen cases cover these rules, bounded
LRU/restart effects and failure ordering. Both real-service phase demos include
an actual broker consumer close/recreate drill: precommit metrics failure leaves
six records replayable; successful processing commits offset6 and a fresh
consumer receives none. This is not an OS-process crash, durable predictor/cache
checkpoint or atomic Kafka/Redis transaction. L08's broader crash/shutdown work
and full December release gates remain open. See [the contract](CORE_RUNBOOK.md#event-isolation-and-replay--xl03).

### XL02 mirror consistency and recovery — 26 November 2026

L02 recovery now checks exact managed-file/manifest inventory and every bounded
payload before the first dataset upload. Startup uses the same gate; missing or
empty metadata cannot silently bypass reconciliation. Duplicate metadata keys,
empty payloads and bounded bad read-back fail closed. Interrupted later uploads
keep verified local data available in degraded mode; retry reconciles all files.
Strict HDFS behavior remains isolated from local state. See [the operational
contract](CORE_RUNBOOK.md#mirror-recovery--xl02), [claim ledger](CLAIM_EVIDENCE.md)
and [native evidence](recovery-native-2026-11-26.json). The real-HDFS CI drill adds
restart denials and a server-side canary to verify no earlier dataset upload on
failed preflight. Full real-service CI remains required. This does not make
recovery a distributed transaction or complete L05/L07/L08 and v1 release gates.

### XL01 isolated configuration checks — 22 November 2026

The three existing service loaders already share `common.contracts`; keep that
single contract. File loading now rejects duplicate/merge-overridden YAML keys,
files above 65,536 bytes, invalid UTF-8 and unreadable files with bounded,
source-free errors. HDFS URL ports and malformed bracket syntax fail before
client construction. Explicit configuration paths override the environment;
an invalid selected path fails instead of silently selecting another file.

`python -m common.check_config` supplies a read-only preflight using PyYAML
alone. All three checked-in profiles and 47 isolated configuration cases pass
in a fresh pytest/PyYAML-only environment. See [the runbook](CORE_RUNBOOK.md#configuration-preflight--xl01)
and [native evidence](config-native-2026-11-22.json). The full existing real-service
CI gates remain required. This extends L01; fair benchmarks, persisted models
and replay/recovery gates remain open for v1. The bounded v0.1.0 tag is available.

### Core acceptance — 17 November 2026

The [bounded core acceptance/claim ledger](CORE_ACCEPTANCE.md) records native
checks and actual clean Linux Kafka/Spark/Redis/HDFS evidence. It explicitly
excludes fair benchmark, model persistence and full December v1.0.0 claims.
All three jobs of the reviewed acceptance commit must pass before v0.1.0 tagging.

### Verified core slice — 12 November 2026

CORE09 update, 15 November: [real HDFS integration](HDFS_INTEGRATION.md) passes
all three clean Linux CI jobs, including strict phase replay, live Hadoop
stop/start, verified-mirror denials/offline writes/recovery and actual browser
states. The native host's Docker remains unavailable; Linux proof is labelled
separately. Final acceptance remains 17 November; fair benchmarks, persisted
models and broader checkpoint/recovery remain December work. The following
CORE06 summary describes the earlier slice and its simulated-storage evidence.

CORE06 now passes 63 boundary checks and a clean-checkout actual Kafka/local
Spark MLlib/Redis replay with browser verification. Configuration/event/path
validation, strict HDFS versus verified mirror policies, atomic cache capacity,
seeded phase changes and measured/modelled timing labels are implemented.
See [current code/check ledger](CLAIM_EVIDENCE.md) and [recorded runbook](CORE_RUNBOOK.md).
The integration cloud is simulated: real HDFS/full-stack integration remains
CORE09, and final acceptance remains 17 November. Model persistence, durable
checkpoints and fair multi-seed/LRU benchmarks are still December work.

The following review describes the original planning baseline, not the current
implementation; its findings are superseded by the code/check ledger above.

Reviewed main `2452ddfede57a555e349ba7c606f210058b7a3ed`: README/architecture guide,
Compose/configuration, workload generator, local Spark aggregation, EMA and MLlib
prediction, placement/cache/storage adapters, metrics, seed and dashboard.

The engine polls Kafka in Python, aggregates a rolling history with local Spark,
scores previous-window hot sets, then reconciles Redis against an authoritative
HDFS/simulated tier. It is not Spark Structured Streaming across remote sites.
No automated test suite or GitHub Actions workflow is tracked at this revision.

Concrete gaps found in code:

- `CloudStore._resolve_backend()` falls back even when policy is `hdfs`, despite
  the comment that this mode requires HDFS; `_fallback()` likewise ignores policy.
- Dataset IDs are joined into local/HDFS paths without validation at this boundary.
- Config loading is untyped and duplicated across services; invalid values can
  reach rate/window/capacity calculations.
- Malformed Kafka JSON/event fields can interrupt deserialisation or the main loop.
- Workload random sources are not seeded; equal-score rankings can depend on set
  iteration order, weakening reproducible comparisons.
- Model volume is declared, but `MlPredictor` has no save/load implementation.
- The cloud `size()` cache can return bytes without a current read while latency
  adds `last_read_ms` from an earlier operation. Separate modelled from measured I/O.
- Kafka auto-commit and startup cache clearing need explicit replay/reset semantics;
  the current main loop has no graceful shutdown/final checkpoint handling.
- `.env` is tracked. Values were not inspected in this planning pass. Review it
  privately and replace tracked runtime configuration with a safe example where
  appropriate; do not assume that tracking alone proves a leaked credential.

## Bounded v1

Finish a reproducible, tested **placement experiment lab**, keeping Kafka, Spark
MLlib, Redis, HDFS and Streamlit. Provide two explicit profiles: local simulated
storage for quick tests, and real HDFS integration. Name the active backend and
latency model in every result. No claim of production multi-region deployment or
guaranteed ML improvement is part of v1.

Validate typed configuration once in a shared module: positive capacities/rates,
finite latency, valid EMA alpha, windows/intervals, bounded dataset count/size and
known backend/predictor values. Require safe dataset IDs at storage boundaries.
Use loopback-bound published ports for the local demo, health checks and pinned
runtime dependencies/images where practical.

Strict `hdfs` mode must fail with a useful error when unavailable. `auto` mode may
switch to a verified mirror and visibly report degradation/recovery. Test missing
mirrors, partial writes, backend recovery and seeded data consistency. Cache
membership and data must stay consistent and capacity must never be exceeded.

Add versioned event validation and a bounded invalid-event/dead-letter path.
Document at-least-once replay and make decision/metric accounting robust to
duplicate events or explicitly deduplicate by event ID. Commit Kafka progress
only after the chosen processing/checkpoint boundary; do not promise exactly-once
behaviour across Kafka and Redis. Handle signals and close clients/Spark cleanly.

## Benchmark design

Record a seeded access trace with phase changes, then replay the same events for
EMA, MLlib and a simple LRU baseline with identical capacity, warm-up and initial
cache state. Compare next-window predictions against unseen next-window demand.
Persist model/version/features and restore only compatible models. Keep training
and evaluation windows separate; current-batch labels must not influence the
prediction used to score that same batch.

Report hit rate, misses/bytes, promotions/evictions, migration bytes, actual I/O
duration, modelled tier/WAN latency and processing duration as distinct metrics.
Use at least three fixed seeds and two capacities on a bounded trace. A result
where ML is worse is valid evidence. Save trace hash, config, versions/hardware
and full results; publish no invented percentage improvement.

## Task sequence and acceptance

| ID | Work unit | Observable acceptance |
| --- | --- | --- |
| L01 | Test harness, CI and validated shared config | Unit suite runs without Kafka/Spark services; invalid config has useful errors |
| L02 | Safe dataset paths and backend policy | Traversal fails; strict HDFS never silently falls back; auto recovery is tested |
| L03 | Event contract and bad-event isolation | Invalid JSON/IDs/timestamps do not kill healthy event processing; counters reconcile |
| L04 | Seeded workload and deterministic ranking | Same seed/config emits identical trace; ties have stable dataset-ID ordering |
| L05 | Predictor persistence and leakage tests | Compatible model reload works; old-window predictions are scored before new labels |
| L06 | Honest metric semantics | Cached size never reuses stale read timing; measured/modelled metrics are labelled separately |
| L07 | Fair replay benchmark | EMA/ML/LRU consume identical traces and initial states; all results and negative findings retained |
| L08 | Replay/checkpoint and shutdown | Controlled crash/restart and duplicate events have documented bounded effects |
| L09 | Compose profiles, HDFS drill and dashboard health | Simulated and real-HDFS runs are distinguishable; degradation/staleness are visible |
| L10 | Release, reproducibility and runbook | Clean clone, tests, integration drill and seeded benchmark meet documented criteria |

## Release evidence

Default pytest isolates pure placement, configuration, ranking and failure
behaviour with fixtures. Integration tests exercise real Redis/Spark and the
real-HDFS profile separately. Include known resource requirements and a
five-minute phase-shift demonstration, benchmark JSON, architecture/data-flow
diagrams and failure/recovery instructions.

`v1.0.0` requires L01–L10, passing checks and honest benchmark evidence. Modelled
WAN latency remains an explicit simulation boundary, even if real HDFS is used.
