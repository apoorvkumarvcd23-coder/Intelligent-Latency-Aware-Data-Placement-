"""Event isolation and commit-order tests; real Kafka replay is an integration gate."""
import json
from types import SimpleNamespace

import fakeredis
import pytest
from redis.exceptions import ConnectionError

from common.contracts import ContractError, event_bytes, parse_event
from common.events import EventGate
from common.workload import SeededWorkload
from processing import publish_and_commit
from test_boundaries import cfg


@pytest.mark.parametrize('field',['version','event_id','dataset_id','ts','size_kb','phase'])
def test_duplicate_json_fields_cannot_be_hidden_by_the_last_value(cfg,field):
    event=SeededWorkload(cfg,1000,'fixed').next_event()
    raw=event_bytes(event)
    marker=json.dumps(field).encode()+b':'
    raw=raw.replace(marker,marker+json.dumps(event[field]).encode()+b', '+marker,1)
    assert raw != event_bytes(event)
    with pytest.raises(ContractError):parse_event(raw,cfg,1000)


@pytest.mark.parametrize('capacity',[True,0,-1,1.0,10001])
def test_dedup_capacity_is_strict_and_bounded(cfg,capacity):
    with pytest.raises(ValueError):EventGate(cfg,max_seen=capacity)


def test_exact_replay_conflict_diagnostics_eviction_and_restart_are_distinct(cfg):
    connection=fakeredis.FakeRedis()
    gate=EventGate(cfg,connection,max_seen=2)
    trace=SeededWorkload(cfg,1000,'fixed')
    a,b,c=[trace.next_event() for _ in range(3)]
    assert gate.accept(event_bytes(a),1000)==a
    assert gate.accept(event_bytes(dict(a,ts=int(a['ts']))),1000) is None
    conflict=dict(a,phase=a['phase']+1)
    assert gate.accept(event_bytes(conflict),1000) is None
    record=json.loads(connection.lindex('lap:invalid-events',0))
    assert set(record)=={'reason','payload_sha256'} and record['reason']=='event_id_conflict'
    assert gate.accept(event_bytes(a),1000) is None  # Conflict did not replace the remembered event.
    assert gate.accept(event_bytes(b),1000) and gate.accept(event_bytes(c),1000)
    assert gate.accept(event_bytes(a),1000)  # Evicted IDs are accepted again.
    assert gate.received==7 and (gate.accepted,gate.invalid,gate.duplicates)==(4,1,2)
    assert gate.conflicts==1 and gate.evictions==2 and len(gate.seen)==2
    assert EventGate(cfg,connection).accept(event_bytes(a),1000)  # Redis is not a durable dedup store.


def test_bad_event_diagnostic_failure_does_not_hide_subsequent_healthy_input(cfg):
    class Broken:
        def pipeline(self):raise ConnectionError('synthetic diagnostic outage')
    gate=EventGate(cfg,Broken())
    assert gate.accept(b'synthetic-invalid',1000) is None
    assert gate.accept(event_bytes(SeededWorkload(cfg,1000,'fixed').next_event()),1000)
    assert gate.stats()['invalid_diagnostic_failures_total']==1
    assert gate.received==gate.accepted+gate.invalid+gate.duplicates==2


@pytest.mark.parametrize('fault',[None,'processing','metrics','commit'])
def test_commit_follows_successful_processing_and_metrics_and_never_runs_on_earlier_failure(cfg,fault):
    calls=[]
    def step(name,result=None):
        calls.append(name)
        if fault==name:raise RuntimeError('synthetic '+name+' failure')
        return result
    loop=SimpleNamespace(cycle=lambda *args:step('processing',{}))
    metrics=SimpleNamespace(publish=lambda snapshot:step('metrics'))
    consumer=SimpleNamespace(commit=lambda:step('commit'))
    gate=EventGate(cfg)
    if fault:
        with pytest.raises(RuntimeError,match=fault):
            publish_and_commit(consumer,loop,metrics,gate,[],1000,0)
    else:
        result=publish_and_commit(consumer,loop,metrics,gate,[],1000,0)
        assert result['received_total']==result['accepted_total']==0
        assert result['dedup_scope']=='bounded process-local LRU; resets on restart'
    assert calls==['processing','metrics','commit'][:{'processing':1,'metrics':2}.get(fault,3)]
