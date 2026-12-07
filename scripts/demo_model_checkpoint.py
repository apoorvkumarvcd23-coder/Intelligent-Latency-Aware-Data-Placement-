"""Use separate Spark processes to verify native MLlib save and reload."""

import argparse
import copy
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory

from config_util import load_config
from main import build_spark
from ml_model import MlPredictor
from model_checkpoint import ModelCheckpoint

PROBE = {'ds_0001': [12., 8., 9., 0., 4.], 'ds_0002': [1., 3., 2., 1., -2.]}


def demonstrate(stage, root, evidence_path):
    config = load_config()
    spark = build_spark()
    try:
        model = MlPredictor(spark, config['ml']['min_samples'])
        checkpoint = ModelCheckpoint(root, config, spark.version)
        if stage == 'train':
            assert not checkpoint.restore(model)
            # Each label is available only when the next window has arrived.
            for observed in range(2, 12):
                previous = observed - 1
                model.add_training_samples({
                    'ds_0001': [float(previous), float(previous - 1), previous * .8, 0., 1.],
                    'ds_0002': [2., 2., 2., float(previous), 0.],
                }, {'ds_0001': observed, 'ds_0002': 2})
            assert model.can_train()
            model.train()
            assert checkpoint.publish(model)
            evidence = {'predictions': model.predict(PROBE), 'train_rows': model.last_train_size}
        else:
            expected = json.loads(evidence_path.read_text(encoding='utf-8'))
            with TemporaryDirectory() as isolated:
                incompatible = copy.deepcopy(config)
                incompatible['placement']['ema_alpha'] /= 2
                other = ModelCheckpoint(root, incompatible, spark.version)
                try:
                    other.restore(model)
                except ValueError as error:
                    assert 'mismatch' in str(error)
                else:
                    raise AssertionError('incompatible checkpoint was loaded')
                assert not model.ready() and not ModelCheckpoint(isolated, config, spark.version).restore(model)
            assert checkpoint.restore(model)
            observed = model.predict(PROBE)
            assert observed.keys() == expected['predictions'].keys()
            assert all(math.isclose(score, expected['predictions'][key], abs_tol=1e-10)
                       for key, score in observed.items())
            assert model.last_train_size == expected['train_rows'] and not model.samples
            evidence = {**expected, 'reload_predictions': observed, 'compatible_reload': True,
                        'incompatible_rejected': True, 'training_buffer_reloaded': False}
        evidence_path.write_text(json.dumps(evidence, indent=2, allow_nan=False) + '\n', encoding='utf-8')
        print(json.dumps(evidence))
    finally:
        spark.stop()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('stage', choices=['train', 'reload'])
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--evidence', type=Path, required=True)
    arguments = parser.parse_args()
    demonstrate(arguments.stage, arguments.root, arguments.evidence)
