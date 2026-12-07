# Fixed, EMA and LRU placement replay

Run `python scripts/bench_policy_replay.py --output policy-replay.json` in the
project's development environment. The report retains trace hashes and per-seed
hit, miss and promotion counts. All policies receive the same five 576-access
traces and start with the same two cached datasets. Fixed keeps those datasets,
EMA uses the last completed batch of 24 accesses to update the next selection,
and LRU updates after each access. The LRU comparator can respond within a batch
and pays for that policy through additional promotions.

On the saved Windows run, mean modelled access cost was 57.36 ms fixed, 44.52 ms
EMA and 8.83 ms LRU. EMA reduced that cost by 22.38% relative to fixed placement
and made 76 promotions. LRU made 252 promotions and had lower modelled access
cost on all five seeds. Initial placement is excluded from promotion counts for
each policy. Each hit costs 2 modelled ms and each miss 80 modelled ms. These
figures exclude actual I/O, WAN and migration time. This replay uses the EMA
ranker from the application with an offline cache simulator and does not score
MLlib or establish a live performance advantage. The actual-service workflows
are covered separately by the integration jobs.
