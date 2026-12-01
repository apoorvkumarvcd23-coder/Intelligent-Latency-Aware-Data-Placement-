"""Fail-stop cycle boundary; Kafka commits are not atomic with Redis effects."""


def publish_and_commit(consumer, loop, metrics, gate, batch, now, phase, **metadata):
    snapshot = loop.cycle(batch,now,phase)
    snapshot.update(metadata)
    snapshot.update(gate.stats())
    snapshot['checkpoint_boundary'] = 'commit attempted after cycle and metrics publication'
    snapshot['dedup_scope'] = 'bounded process-local LRU; resets on restart'
    metrics.publish(snapshot)
    consumer.commit()  # Synchronous; any failure exits the caller without another cycle.
    return snapshot
