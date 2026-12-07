"""Evaluate a fitted MLlib predictor and cache baselines on future trace windows."""

import argparse
from collections import Counter, OrderedDict
import hashlib
import json
from pathlib import Path

from common.contracts import event_bytes, load_config
from common.workload import SeededWorkload
from ml_model import MlPredictor
from popularity import EmaPopularity

SEEDS = (7, 17, 29)
CAPACITIES = (2, 4)
WARMUP = 8
EVALUATION = 16


def feature_history(batches, config):
    ema = EmaPopularity(config['placement']['ema_alpha'])
    last_access, previous, features = {}, {}, []
    horizon = config['placement']['window_seconds']
    rolling = []
    for batch in batches:
        ema.update(Counter(event['dataset_id'] for event in batch))
        now = batch[-1]['ts']
        rolling = [event for event in rolling + batch if event['ts'] >= now - horizon]
        counts = Counter(event['dataset_id'] for event in rolling)
        last_access.update((event['dataset_id'], event['ts']) for event in batch)
        rows = {}
        for key in sorted(ema.scores):
            recent, prior = counts[key], previous.get(key, 0)
            recency = min(now - last_access[key], horizon * 3)
            rows[key] = [float(recent), float(prior), ema.score_of(key), recency, float(recent - prior)]
        features.append((rows, counts, ema.scores.copy()))
        previous = counts
    return features


def compare_policies(batches, features, predicted, capacity, initial_order, config):
    names = ('fixed', 'ema', 'mllib', 'lru')
    initial = initial_order[:capacity]
    cache = {name: set(initial) for name in names if name != 'lru'}
    lru = OrderedDict.fromkeys(initial)
    counters = {name: {'hits': 0, 'accesses': 0, 'promotions': 0} for name in names}
    for index, batch in enumerate(batches[WARMUP:], start=WARMUP):
        forecasts = {'ema': features[index - 1][2], 'mllib': predicted[index - 1]}
        for name, ranking in forecasts.items():
            selected = MlPredictor.top_k(ranking, capacity)
            selected.extend(sorted(cache[name].difference(selected))[:capacity - len(selected)])
            next_cache = set(selected)
            counters[name]['promotions'] += len(next_cache - cache[name])
            cache[name] = next_cache
        for event in batch:
            key = event['dataset_id']
            for name, members in {**cache, 'lru': lru}.items():
                counters[name]['hits'] += key in members
                counters[name]['accesses'] += 1
            if key not in lru:
                lru.popitem(last=False)
                lru[key] = None
                counters['lru']['promotions'] += 1
            lru.move_to_end(key)
    for result in counters.values():
        hits, total = result['hits'], result['accesses']
        result['hit_rate'] = hits / total
        result['modelled_access_ms'] = (hits * config['edge']['latency_ms']
                                        + (total - hits) * config['cloud']['latency_ms']) / total
        result['promoted_payload_bytes'] = result['promotions'] * config['datasets']['size_kb'] * 1024
    return counters


def benchmark(config_path):
    from main import build_spark

    config = load_config(config_path)
    keys = [f'ds_{i:04d}' for i in range(1, config['datasets']['count'] + 1)]
    batch_size = round(config['workload']['rate_per_sec'] * config['placement']['decision_interval_seconds'])
    if len(keys) < max(CAPACITIES) or not 1 <= batch_size <= 500:
        raise ValueError('this benchmark requires at least four datasets and 1–500 events per batch')
    observations = []
    spark = build_spark()
    try:
        for seed in SEEDS:
            config['workload']['seed'] = seed
            trace = SeededWorkload(config, 1700000000, 'mllib-benchmark-v1')
            batches = [[trace.next_event() for _ in range(batch_size)] for _ in range(WARMUP + EVALUATION)]
            history = feature_history(batches, config)
            model = MlPredictor(spark, config['ml']['min_samples'])
            for label_index in range(1, WARMUP):
                model.add_training_samples(history[label_index - 1][0], history[label_index][1])
            if not model.can_train():
                raise RuntimeError('insufficient warm-up observations for configured training minimum')
            model.train()
            # Score precomputed past-window features in one transform. No evaluation
            # labels are passed to fit, and score for index i uses features from i-1.
            inputs = {f'{index}:{key}': row for index in range(WARMUP - 1, len(history) - 1)
                      for key, row in history[index][0].items()}
            predictions = {}
            for compound, score in model.predict(inputs).items():
                index, key = compound.split(':', 1)
                predictions.setdefault(int(index), {})[key] = score
            assert set(predictions) == set(range(WARMUP - 1, len(history) - 1))
            digest = hashlib.sha256(b'\n'.join(event_bytes(e) for b in batches for e in b)).hexdigest()
            for capacity in CAPACITIES:
                result = compare_policies(batches, history, predictions, capacity, keys, config)
                assert all(out['accesses'] == EVALUATION * batch_size for out in result.values())
                row = {'seed': seed, 'capacity': capacity, 'trace_sha256': digest,
                       'training_rows': model.last_train_size, 'policies': result}
                observations.append(row)
                print(json.dumps(row, allow_nan=False), flush=True)
        return {'spark_version': spark.version, 'warmup_batches': WARMUP, 'evaluation_batches': EVALUATION,
                'batch_size': batch_size, 'config_sha256': hashlib.sha256(config_path.read_bytes()).hexdigest(),
                'observations': observations,
                'scope': 'Offline fixed-after-warmup MLlib. Modelled tier latency excludes migration and IO. '
                         'LRU updates per access. The warm-up dataset is contiguous with evaluation.'}
    finally:
        spark.stop()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    args.output.write_text(json.dumps(benchmark(args.config), indent=2, allow_nan=False) + '\n', encoding='utf-8')
