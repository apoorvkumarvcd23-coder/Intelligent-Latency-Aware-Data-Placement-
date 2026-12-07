# Local v1 acceptance

The Docker lab runs Kafka, a Python consumer with local Spark SQL and MLlib, a bounded Redis edge cache and either a simulated or actual HDFS backend. Use the [core replay](CORE_RUNBOOK.md) and [strict HDFS steps](HDFS_INTEGRATION.md) on a machine with Docker Compose v2. Run these profiles in dedicated Compose projects before removing their disposable volumes.

| Claim | Reproducible evidence |
|---|---|
| Forecast demand with real Spark MLlib | [Multi-seed controlled benchmark](MLLIB_POLICY_BENCHMARK.md) and [raw per-seed outcomes](mllib-policy-benchmark-2026-12-07.json) |
| Retain model predictions across processes | [Checkpoint protocol and artifact](MODEL_CHECKPOINT.md) |
| Stop safely and resume a committed Kafka group | Core CI artifact engine-restart.json records next offsets 1 and 2, two clean exits and no replay of the prior committed event |
| Recover after a real HDFS interruption | HDFS CI artifact captures strict read denial, bounded auto-mode verification and ten checksummed readbacks before returning to HDFS |
| Expose freshness and separate cost components | [Browser recovery screenshot](evidence/2026-12-07/hdfs-recovered.png) and core CI placement-stale.png |

The [clean Linux integration run](https://github.com/apoorvkumarvcd23-coder/Intelligent-Latency-Aware-Data-Placement-/actions/runs/47790049482) includes both storage profiles, normal and stale Chromium states, and the separate precommit Kafka replay test. Each ordinary replay accepted 144 of 148 events, rejecting three invalid events and suppressing one duplicate.

At capacities two and four, MLlib reduced the **modelled tier component** by **27.03%** and **20.16%** against static placement over 1,152 seeded accesses per capacity. LRU had the lowest modelled cost in this workload. Use the benchmark report for model fit, train/test boundary, migration counts and unfavorable cases. Storage request I/O is separately measured. The lab has no cross-region production latency or exactly-once claim.
