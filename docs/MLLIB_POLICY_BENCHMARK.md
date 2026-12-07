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
