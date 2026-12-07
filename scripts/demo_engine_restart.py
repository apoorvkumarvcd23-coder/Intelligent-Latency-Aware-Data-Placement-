"""Exercise graceful process exit and committed Kafka offsets in the real stack."""

import argparse
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from uuid import uuid4

from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic
import redis
import yaml

from common.contracts import event_bytes, event_identifier, load_config


def wait_for(process, get_result, description, timeout=80):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f'engine exited {process.returncode} while waiting for {description}')
        result = get_result()
        if result:
            return result
        time.sleep(.15)
    raise TimeoutError(f'waiting for {description}')


def demonstrate(config_path, output):
    config = load_config(config_path)
    suffix = uuid4().hex[:8]
    config['kafka']['topic'] = topic = f'restart-{suffix}'
    config['metrics']['redis_key_prefix'] = prefix = f'restart-{suffix}'
    config['placement']['predictor'] = 'ema'
    brokers = config['kafka']['bootstrap_servers']
    client = redis.Redis(host=config['edge']['redis_host'], port=config['edge']['redis_port'])
    partition = TopicPartition(topic, 0)
    admin = KafkaAdminClient(bootstrap_servers=brokers)
    producer = KafkaProducer(bootstrap_servers=brokers, acks='all')
    observer = KafkaConsumer(bootstrap_servers=brokers, group_id='placement-engine',
                             enable_auto_commit=False)
    admin.create_topics([NewTopic(topic, 1, 1)])

    def latest():
        raw = client.get(prefix + ':metrics:latest')
        return json.loads(raw) if raw else {}

    def send(index):
        event = {'version': 1, 'event_id': event_identifier(suffix, index), 'dataset_id': 'ds_0001',
                 'ts': time.time(), 'phase': 0, 'size_kb': config['datasets']['size_kb']}
        producer.send(topic, value=event_bytes(event)).get(timeout=15)

    try:
        with TemporaryDirectory(prefix='placement-restart-') as directory:
            root = Path(directory)
            path = root / 'config.yaml'
            path.write_text(yaml.safe_dump(config), encoding='utf-8')
            environment = {**os.environ, 'PLACEMENT_CONFIG': str(path), 'PLACEMENT_MODEL_DIR': ''}

            def run(stage, expected_offset, index):
                client.delete(prefix + ':metrics:latest')
                log_path = output.parent / f'engine-{stage}.log'
                with log_path.open('w', encoding='utf-8') as log:
                    process = subprocess.Popen([sys.executable, 'main.py'], env=environment,
                                               stdout=log, stderr=subprocess.STDOUT)
                    try:
                        first = wait_for(process, latest, 'first running cycle')
                        assert first['accepted_total'] == 0 and first['served'] == 0
                        send(index)
                        wait_for(process, lambda: latest().get('accepted_total') == 1, 'one accepted event')
                        wait_for(process, lambda: observer.committed(partition) == expected_offset,
                                 'committed offset after publication')
                        process.send_signal(signal.SIGTERM)
                        assert process.wait(timeout=40) == 0
                        return {'process_id': process.pid, 'exit': process.returncode,
                                'accepted_after_start': 1, 'committed_next_offset': expected_offset}
                    finally:
                        if process.poll() is None:
                            process.kill()
                            process.wait(timeout=10)

            first_run = run('first', 1, 0)
            second_run = run('replacement', 2, 1)
            return {'first': first_run, 'replacement': second_run, 'topic': topic,
                    'prior_committed_event_replayed': False,
                    'scope': 'Actual graceful SIGTERM after commit and fresh engine start. '
                             'Precommit failure replay is a separate demo. No exactly-once claim.'}
    finally:
        observer.close(autocommit=False)
        producer.close(timeout=5)
        admin.close()
        client.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    report = demonstrate(args.config, args.output)
    args.output.write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(report))
