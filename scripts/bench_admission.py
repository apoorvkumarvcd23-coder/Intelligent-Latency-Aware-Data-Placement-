"""Benchmark second-touch against LRU on the same actual Redis/HDFS reads."""

import argparse
import copy
import hashlib
import json
from pathlib import Path
import random
import statistics
import time
from uuid import uuid4

from common.contracts import load_config
from edge_cache import EdgeCache
from hdfs_client import CloudStore
from placement import PlacementEngine


def trace(kind, seed):
    rng = random.Random(seed)
    result = []
    for block in range(12):
        hot = list(range(1, 5)) if kind != 'shift' or block < 6 else list(range(5, 9))
        for index in range(12):
            if kind == 'scan' and index < 8:
                result.append(9 + 8 * block + index)
            else:
                result.append(rng.choice(hot))
    return result


def benchmark(config):
    if config['cloud']['backend'] != 'hdfs':
        raise ValueError('This benchmark requires strict HDFS')
    run_id = uuid4().hex[:14]
    config['cloud']['base_path'] += '/admission-' + run_id
    config['edge']['capacity'] = 4
    cloud = CloudStore(config)
    payloads = {
        index: random.Random(index).randbytes(4096)
        for index in range(1, 105)
    }
    checksums = {index: hashlib.sha256(data).hexdigest() for index, data in payloads.items()}
    for index, data in payloads.items():
        cloud.write(f'ds_{index:04d}', data)
    observations = []
    for scenario in ('steady', 'scan', 'shift'):
        for seed in (7, 19):
            order = ('lru', 'second_touch') if seed == 7 else ('second_touch', 'lru')
            accesses = trace(scenario, seed)
            for policy in order:
                cfg = copy.deepcopy(config)
                cfg['placement']['admission'] = policy
                cfg['metrics']['redis_key_prefix'] = f'admission-{run_id}-{policy}'
                edge = EdgeCache(cfg)
                try:
                    edge.clear()
                    engine = PlacementEngine(cfg, cloud, edge)
                    timings = []
                    misses = 0
                    for index in accesses:
                        start = time.perf_counter_ns()
                        data, hit = engine.read(f'ds_{index:04d}')
                        timings.append((time.perf_counter_ns() - start) / 1e6)
                        misses += int(not hit)
                        if hashlib.sha256(data).hexdigest() != checksums[index]:
                            raise RuntimeError('Unexpected bytes from edge or HDFS')
                    observations.append({
                        'scenario': scenario, 'seed': seed, 'policy': policy,
                        'trace_sha256': hashlib.sha256(json.dumps(accesses).encode()).hexdigest(),
                        'requests': len(accesses), 'checksum_matches': len(accesses),
                        'hdfs_read_bytes': misses * 4096,
                        'redis_promoted_bytes': engine.migration_bytes_total,
                        'median_ms': statistics.median(timings),
                        'p95_ms': sorted(timings)[(95 * len(timings) + 99) // 100 - 1],
                        'samples_ms': timings,
                    })
                    print(json.dumps({k: v for k, v in observations[-1].items()
                                      if k != 'samples_ms'}), flush=True)
                finally:
                    edge.clear()
                    edge.redis().close()
    return {
        'storage': 'Redis and strict WebHDFS',
        'capacity_datasets': 4,
        'scope': 'Docker-local I/O including admissions, checksum outside timing, no WAN model.',
        'observations': observations,
    }


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    args.output.write_text(json.dumps(benchmark(load_config(args.config)), indent=2) + '\n',
                           encoding='utf-8')
