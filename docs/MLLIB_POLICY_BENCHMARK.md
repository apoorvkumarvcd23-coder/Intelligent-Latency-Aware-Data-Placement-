# MLlib placement on future replay windows

Actual Spark MLlib fits one model per trace seed on the first eight windows.
Only labels already observed by the end of warm-up are included. The fitted
model then evaluates 16 later windows of 24 events each. Cache choices before
each window use earlier features. All four policies start evaluation with the
same eligible initial cache and event order. EMA and MLlib update placement
at window boundaries. LRU reacts after each access and its promotions count.

| Cache capacity | Fixed | EMA | MLlib | LRU |
| --- | ---: | ---: | ---: | ---: |
| 2 datasets | 55.35 ms | 45.27 ms | 40.39 ms | 9.52 ms |
| 4 datasets | 30.23 ms | 25.49 ms | 24.14 ms | 5.66 ms |

These means use 1,152 evaluation events per capacity across seeds 7, 17 and 29.
MLlib reduced the mean modelled tier cost against fixed placement by **27.03%**
at capacity two and **20.16%** at capacity four. At capacity two, MLlib made 61
promotions versus EMA's 35 and LRU's 111. At capacity four, MLlib made 80
promotions versus EMA's 48 and LRU's 54. LRU had lower modelled access cost on
every seed and capacity. On seed 7 at capacity four, fixed also beat MLlib.

The [full results by seed and capacity](mllib-policy-benchmark-2026-12-07.json)
retain each loss. The cost assigns 2 ms per hit and 80 ms per miss and excludes
measured storage I/O and movement time. The trace is synthetic. These modelled
results describe the replay policies and do not claim real WAN speedups.
[Actual Spark CI run](https://github.com/apoorvkumarvcd23-coder/Intelligent-Latency-Aware-Data-Placement-/actions/runs/47787127914).

## Optional read-time admission

`placement.admission` also accepts `lru` and `second_touch`. These modes
manage Redis on each read. The existing default, `predictor`, places data
at decision boundaries. Both prediction streams still run in the read-time
modes for comparison. `cache_admission` names the policy that moves bytes.

Second-touch admission keeps a bounded history of recent misses and requires
a second access before promotion. Resident entries are evicted in LRU order.
The recent-miss history holds at most four times the cache capacity.
`scripts/bench_admission.py` measures actual Redis and strict WebHDFS I/O
with steady hot sets, one-off scans and hot-set shifts. It records every
access time, checks the returned payload against an independent SHA-256
value, and counts bytes read from HDFS and promoted into Redis.

On 9 December, both policies replayed identical seeded traces with four
cache slots and 4 KiB payloads in a Docker-local Redis/Hadoop lab. Each
scenario had 288 requests per policy across seeds 7 and 19. All 1,728
readbacks matched their SHA-256 values.

| Scenario | HDFS bytes, LRU → second touch | Redis promoted bytes, LRU → second touch |
| --- | ---: | ---: |
| Steady | 32,768 → 65,536 | 32,768 → 32,768 |
| Scan-heavy | 1,044,480 → 868,352 | 1,044,480 → 32,768 |
| Hot-set shift | 65,536 → 131,072 | 65,536 → 65,536 |

On the scan trace, the reduction was 16.86% for HDFS payload reads and
96.86% for Redis promotion payload. Waiting for a second reference doubled
HDFS traffic on the steady and shift traces. Measured p95 latency was mixed
across seeds. [Raw per-request timings and trace hashes](admission-hdfs-benchmark-2026-12-09.json)
include misses, warm-up from an empty cache and the admission write path.

To repeat with the disposable HDFS Compose stack ready, run
`docker compose -f compose.hdfs-demo.yml run --rm --no-deps demo python bench_admission.py --config /app/config/core-hdfs.yaml --output /artifacts/admission.json`.
