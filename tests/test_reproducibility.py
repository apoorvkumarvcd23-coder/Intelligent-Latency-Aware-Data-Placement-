"""Reproducibility at the model input boundary, without training/model mocks."""
from itertools import permutations

from ml_model import MlPredictor
from popularity import EmaPopularity
from common.workload import SeededWorkload
from test_boundaries import cfg


def test_training_buffer_uses_dataset_order_before_bounded_truncation():
    features = {'ds_0001':[1.,0.,1.,0.,1.],
                'ds_0002':[2.,0.,2.,0.,2.], 'ds_0003':[3.,0.,3.,0.,3.]}
    models = []
    for order in permutations(features):
        model = MlPredictor(None,2,max_buffer=2)
        model.add_training_samples({ds:features[ds] for ds in order},
                                   {'ds_0001':10,'ds_0002':20,'ds_0003':30})
        models.append(model.samples)
    assert all(rows==[[2.,0.,2.,0.,2.,20.],[3.,0.,3.,0.,3.,30.]] for rows in models)
    assert features['ds_0001']==[1.,0.,1.,0.,1.]


def test_run_identity_and_start_change_wire_identity_but_not_seeded_accesses(cfg):
    first = SeededWorkload(cfg,1000,'first')
    second = SeededWorkload(cfg,2000,'second')
    a,b = ([trace.next_event() for _ in range(80)] for trace in (first,second))
    assert [e['dataset_id'] for e in a]==[e['dataset_id'] for e in b]
    assert [e['phase'] for e in a]==[e['phase'] for e in b]
    assert {e['event_id'] for e in a}.isdisjoint(e['event_id'] for e in b)
    assert all(abs((y['ts']-x['ts'])-1000)<1e-9 for x,y in zip(a,b))


def test_rank_ties_ignore_input_permutation_and_nonfinite_ml_scores():
    ids = ['ds_0004','ds_0003','ds_0002','ds_0001']
    for order in permutations(ids):
        ema = EmaPopularity(.5)
        ema.update(dict.fromkeys(order,2))
        ema.update(dict.fromkeys(reversed(order),0))
        scores = dict.fromkeys(order,-0.)
        scores.update(ds_0005=float('nan'),ds_0006=float('inf'),ds_0007=float('-inf'))
        assert ema.top_k(2)==MlPredictor.top_k(scores,2)==['ds_0001','ds_0002']
