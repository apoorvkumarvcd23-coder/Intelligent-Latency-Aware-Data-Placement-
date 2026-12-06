"""Offline same-trace and ranking checks across fresh hash-randomized processes."""
import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import subprocess
import sys

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT/'services/placement_engine')]

from common.contracts import event_bytes, load_config, parse_event
from common.workload import SeededWorkload
from ml_model import MlPredictor
from popularity import EmaPopularity


def probe(seed, reverse, count, start, run_id):
    cfg = load_config(ROOT/'config/core-demo.yaml')
    cfg['workload']['seed'] = seed
    # Global random state must not affect either instance-owned RNG.
    random.seed(99 if reverse else 1)
    np.random.seed(99 if reverse else 1)
    trace = SeededWorkload(cfg,start,run_id)
    events = [trace.next_event() for _ in range(count)]
    for event in events:
        assert parse_event(event_bytes(event),cfg,event['ts']) == event
    wire = b'\n'.join(event_bytes(event) for event in events)
    ids = list({'ds_0004','ds_0002','ds_0001','ds_0003'})
    if reverse:
        ids.reverse()
    ema = EmaPopularity(.5)
    ema.update(dict.fromkeys(ids,2))
    ema.update(dict.fromkeys(ids,0))
    predictions = dict.fromkeys(ids,1.)
    predictions.update(ds_0005=float('nan'),ds_0006=float('inf'),ds_0007=float('-inf'))
    model = MlPredictor(None,2,max_buffer=2)
    features = {ds:[float(ds[-1]),0.,.5,0.,1.] for ds in ids}
    original = copy.deepcopy(features)
    model.add_training_samples(features,{ds:int(ds[-1])*10 for ds in ids})
    assert features == original
    ranking = {'ema':ema.top_k(2),'ml_static_score_ranking':MlPredictor.top_k(predictions,2),
               'retained_training_rows':model.samples}
    assert ranking['ema'] == ranking['ml_static_score_ranking'] == ['ds_0001','ds_0002']
    assert model.samples == [[3.,0.,.5,0.,1.,30.],[4.,0.,.5,0.,1.,40.]]
    selected = {'datasets':cfg['datasets'],'workload':cfg['workload'],
                'start':start,'run_id':run_id,'count':count}
    return {'seed':seed,'inputs':selected,
            'inputs_sha256':hashlib.sha256(json.dumps(selected,sort_keys=True).encode()).hexdigest(),
            'wire_sha256':hashlib.sha256(wire).hexdigest(),'wire':wire.decode(),
            'phase_hot_sets':[trace.phase_order(i)[:2] for i in range(3)],
            'phases':sorted({e['phase'] for e in events}),'ranking':ranking}


def demonstrate(out,count,start,run_id):
    out.mkdir(parents=True,exist_ok=False)
    results = []
    for seed in [7,17,29]:
        reference = None
        runs = []
        for hash_seed in ['1','7','123']:
            for reverse in [False,True]:
                command = [sys.executable,str(Path(__file__).resolve()),'--worker',
                           '--seed',str(seed),'--count',str(count),'--start',str(start),
                           '--run-id',run_id]
                if reverse:
                    command.append('--reverse')
                child = subprocess.run(command,cwd=ROOT,capture_output=True,text=True,timeout=30,
                                       env={**os.environ,'PYTHONHASHSEED':hash_seed})
                if child.returncode:
                    raise RuntimeError('Reproducibility child failed: '+child.stderr[-1000:])
                current = json.loads(child.stdout)
                if reference is None:
                    reference = current
                assert current == reference, 'Process hash/order/global-RNG changed result'
                runs.append({'pythonhashseed':hash_seed,'reverse_input_order':reverse})
        filename = f"seed-{seed}.jsonl"
        wire = reference.pop('wire').encode()
        # No final newline: same canonical hash basis as the actual service demo.
        (out/filename).write_bytes(wire)
        assert hashlib.sha256((out/filename).read_bytes()).hexdigest()==reference['wire_sha256']
        results.append({**reference,'trace_file':filename,'processes':runs})
    assert len({r['wire_sha256'] for r in results})==3
    return {'status':'passed','platform':platform.system(),'python':platform.python_version(),
            'numpy':np.__version__,'processes':18,'cases':results,
            'limits':'Fixed start/run_id/event count plus selected workload/data configuration and runtime '
                     'are replay inputs. Live generator uses wall time and fresh run IDs intentionally. '
                     'Static ML score ranking/training-buffer checks do not train Spark or prove '
                     'learned prediction repeatability, fair benchmark, persistence or v1 acceptance.'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--worker',action='store_true',help=argparse.SUPPRESS)
    parser.add_argument('--reverse',action='store_true',help=argparse.SUPPRESS)
    parser.add_argument('--seed',type=int,default=17,help=argparse.SUPPRESS)
    parser.add_argument('--count',type=int,default=144)
    parser.add_argument('--start',type=float,default=1700000000.)
    parser.add_argument('--run-id',default='core06-fixture-v1')
    parser.add_argument('--artifacts',type=Path)
    args = parser.parse_args()
    if not 1<=args.count<=4096:
        parser.error('count must be between1 and4096')
    if not np.isfinite(args.start) or args.start<0 or not args.run_id or len(args.run_id)>128:
        parser.error('choose finite nonnegative start and1-128 character run-id')
    if not 0<=args.seed<2**32:
        parser.error('seed must be an unsigned32-bit integer')
    if args.worker:
        print(json.dumps(probe(args.seed,args.reverse,args.count,args.start,args.run_id)))
    else:
        if args.artifacts is None:
            parser.error('--artifacts is required')
        report = demonstrate(args.artifacts.resolve(),args.count,args.start,args.run_id)
        (args.artifacts/'reproducibility.json').write_text(json.dumps(report,indent=2)+'\n')
        print(json.dumps({'status':report['status'],'processes':18,
                          'trace_sha256':{str(r['seed']):r['wire_sha256'] for r in report['cases']}}))


if __name__=='__main__':
    main()
