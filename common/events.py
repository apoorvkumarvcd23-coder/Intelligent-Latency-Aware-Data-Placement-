"""Bounded per-process deduplication and metadata-only invalid-event records."""
from collections import OrderedDict
import hashlib
import json
from redis.exceptions import RedisError

from common.contracts import ContractError, parse_event


class EventGate:
    def __init__(self, cfg, redis_conn=None, max_seen=10000):
        if type(max_seen) is not int or not 1 <= max_seen <= 10000:
            raise ValueError('max_seen must be an integer from 1 to 10000')
        self.cfg, self.redis = cfg, redis_conn
        self.seen = OrderedDict()
        self.max_seen = max_seen
        self.accepted = self.invalid = self.duplicates = 0
        self.received = self.conflicts = self.evictions = self.diagnostic_failures = 0

    def _reject(self, raw, reason):
        self.invalid += 1
        if self.redis is not None:
            key = self.cfg['metrics']['redis_key_prefix'] + ':invalid-events'
            sample = raw[:4096] if isinstance(raw, bytes) else b'nonbytes'
            record = json.dumps({'reason':reason,
                                 'payload_sha256':hashlib.sha256(sample).hexdigest()})
            try:
                pipe = self.redis.pipeline()
                pipe.lpush(key,record)
                pipe.ltrim(key,0,99)
                pipe.execute()
            except RedisError:
                # Diagnostics are best effort; metrics/processing failures still prevent commit.
                self.diagnostic_failures += 1

    def stats(self):
        return {'received_total':self.received,'accepted_total':self.accepted,
                'invalid_total':self.invalid,'duplicates_total':self.duplicates,
                'event_id_conflicts_total':self.conflicts,'dedup_evictions_total':self.evictions,
                'invalid_diagnostic_failures_total':self.diagnostic_failures,
                'dedup_entries':len(self.seen),'dedup_capacity':self.max_seen}

    def accept(self, raw, now):
        self.received += 1
        try:
            event = parse_event(raw, self.cfg, now)
        except ContractError:
            self._reject(raw,'invalid_access_event')
            return None
        identity = event['event_id']
        # Timestamp int/float spellings denote the same validated numeric event.
        canonical = dict(event,ts=float(event['ts']))
        fingerprint = hashlib.sha256(json.dumps(canonical,sort_keys=True).encode()).hexdigest()
        if identity in self.seen:
            if self.seen[identity] != fingerprint:
                self.conflicts += 1
                self._reject(raw,'event_id_conflict')
                return None
            self.duplicates += 1
            self.seen.move_to_end(identity)
            return None
        self.seen[identity] = fingerprint
        if len(self.seen) > self.max_seen:
            self.seen.popitem(last=False)
            self.evictions += 1
        self.accepted += 1
        return event
