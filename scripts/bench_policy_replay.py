"""Compare fixed placement, production EMA ranking and LRU on synthetic traces."""

import argparse
from collections import Counter, OrderedDict
import hashlib
import json
from pathlib import Path
import platform
import statistics
import sys

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / 'services/placement_engine')]

from common.contracts import load_config
from common.workload import SeededWorkload
from popularity import EmaPopularity

SEEDS = (7, 11, 17, 23, 29)
PHASES = 12


def replay(events, capacity, batch_size, dataset_ids, alpha):
    """Use the same initial cache, and score each access before it can affect placement."""
    initial = tuple(dataset_ids[:capacity])
    ema = EmaPopularity(alpha)
    adaptive = set(initial)
    fixed = set(initial)
    lru = OrderedDict.fromkeys(initial)
    hits = dict.fromkeys(('fixed', 'ema', 'lru'), 0)
    promotions = dict.fromkeys(hits, 0)
    for start in range(0, len(events), batch_size):
        window = events[start:start + batch_size]
        for event in window:
            key = event['dataset_id']
            hits['fixed'] += key in fixed
            hits['ema'] += key in adaptive
            hits['lru'] += key in lru
            if key not in lru:
                lru.popitem(last=False)
                lru[key] = None
                promotions['lru'] += 1
            lru.move_to_end(key)
        ema.update(Counter(event['dataset_id'] for event in window))
        # Do not count a placement decision made after the trace ends.
        if start + batch_size < len(events):
            # Fill otherwise unused slots with currently cached datasets in stable order.
            selected = ema.top_k(capacity)
            selected.extend(sorted(adaptive.difference(selected))[:capacity - len(selected)])
            next_cache = set(selected)
            promotions['ema'] += len(next_cache - adaptive)
            adaptive = next_cache
            assert len(adaptive) == len(lru) == capacity
    return hits, promotions


def run(config_path):
    config = load_config(config_path)
    capacity = config['placement']['top_k']
    rate = config['workload']['rate_per_sec']
    batch = round(rate * config['placement']['decision_interval_seconds'])
    per_phase = round(rate * config['workload']['phase_seconds'])
    keys = [f'ds_{i:04d}' for i in range(1, config['datasets']['count'] + 1)]
    if batch < 1 or per_phase < 1 or not 1 <= capacity <= len(keys):
        raise ValueError('configuration does not support a nonempty bounded replay')
    edge_ms, cloud_ms = config['edge']['latency_ms'], config['cloud']['latency_ms']
    observations = []
    for seed in SEEDS:
        config['workload']['seed'] = seed
        trace = SeededWorkload(config, 1700000000, 'policy-benchmark-v1')
        events = [trace.next_event() for _ in range(PHASES * per_phase)]
        hits, promotions = replay(events, capacity, batch, keys, config['placement']['ema_alpha'])
        total = len(events)
        observations.append({
            'seed': seed, 'events': total,
            'trace_sha256': hashlib.sha256(json.dumps(events, sort_keys=True).encode()).hexdigest(),
            'policies': {policy: {
                'hits': count, 'misses': total - count,
                'hit_rate': count / total, 'promotions': promotions[policy],
                'modelled_mean_access_ms': (count * edge_ms + (total - count) * cloud_ms) / total,
            } for policy, count in hits.items()},
        })
    averages = {
        policy: statistics.mean(row['policies'][policy]['modelled_mean_access_ms'] for row in observations)
        for policy in ('fixed', 'ema', 'lru')
    }
    return {
        'scope': 'Offline modelled tier cost. Excludes measured storage IO and migration time. No MLlib comparison.',
        'python': platform.python_version(), 'numpy': np.__version__,
        'config_sha256': hashlib.sha256(config_path.read_bytes()).hexdigest(),
        'capacity_datasets': capacity, 'events_per_decision': batch, 'phases_per_seed': PHASES,
        'edge_tier_ms': edge_ms, 'cloud_tier_ms': cloud_ms, 'initial_cache': keys[:capacity],
        'mean_modelled_ms': averages,
        'ema_reduction_vs_fixed_pct': (100 * (1 - averages['ema'] / averages['fixed'])
                                       if averages['fixed'] else None),
        'observations': observations,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, default=ROOT / 'config/core-demo.yaml')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    result = run(args.config)
    args.output.write_text(json.dumps(result, indent=2) + '\n', encoding='utf-8')
    print(json.dumps({key: val for key, val in result.items() if key != 'observations'}, indent=2))


if __name__ == '__main__':
    main()
