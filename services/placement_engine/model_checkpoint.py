"""A single engine publishes immutable MLlib artifacts through an atomic pointer."""

import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
from tempfile import TemporaryDirectory
from uuid import uuid4

from ml_model import FEATURES


class ModelCheckpoint:
    def __init__(self, root, config, spark_version):
        self.root = Path(root).resolve()
        configuration = {key: config[key] for key in ('placement', 'ml', 'datasets')}
        self.contract = {
            'version': 1, 'spark': spark_version, 'features': FEATURES.copy(),
            'configuration_sha256': hashlib.sha256(
                json.dumps(configuration, sort_keys=True, allow_nan=False).encode()
            ).hexdigest(),
        }

    def restore(self, predictor):
        pointer = self.root / 'current.json'
        if not pointer.exists():
            return False
        if not pointer.is_file() or pointer.is_symlink() or pointer.stat().st_size > 16384:
            raise ValueError('invalid model checkpoint pointer')
        metadata = json.loads(pointer.read_bytes())
        if not isinstance(metadata, dict) or set(metadata) != {'contract', 'generation', 'train_size'}:
            raise ValueError('invalid model checkpoint metadata')
        generation, size = metadata['generation'], metadata['train_size']
        if metadata['contract'] != self.contract:
            raise ValueError('model checkpoint version, Spark, features or configuration mismatch')
        if (not isinstance(generation, str) or not re.fullmatch(r'model-[0-9a-f]{32}', generation)
                or type(size) is not int or not predictor.min_samples <= size <= predictor.max_buffer):
            raise ValueError('invalid model checkpoint generation or training size')
        artifact = self.root / generation
        if artifact.is_symlink() or not artifact.is_dir():
            raise ValueError('missing model checkpoint artifact')
        from pyspark.ml.regression import LinearRegressionModel
        candidate = LinearRegressionModel.load(str(artifact))
        coefficients = candidate.coefficients
        if (len(coefficients) != len(FEATURES) or not all(math.isfinite(v) for v in coefficients)
                or not math.isfinite(candidate.intercept)):
            raise ValueError('model checkpoint requires the expected finite coefficients and intercept')
        predictor.model = candidate
        predictor.last_train_size = size
        predictor.origin = 'restored'
        return True

    def publish(self, predictor):
        if not predictor.ready():
            return False
        self.root.mkdir(parents=True, exist_ok=True)
        generation = f'model-{uuid4().hex}'
        with TemporaryDirectory(prefix='.checkpoint-', dir=self.root) as temporary:
            stage = Path(temporary)
            artifact = stage / 'model'
            predictor.model.write().save(str(artifact))
            metadata = {'contract': self.contract, 'generation': generation,
                        'train_size': predictor.last_train_size}
            pending = stage / 'current.json'
            with pending.open('w', encoding='utf-8') as handle:
                json.dump(metadata, handle, allow_nan=False)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(artifact, self.root / generation)
            os.replace(pending, self.root / 'current.json')
        # Only the engine that owns this volume writes checkpoint generations.
        # Cleanup happens after publication so a failed save retains the prior model.
        for previous in self.root.iterdir():
            if (previous.name != generation and re.fullmatch(r'model-[0-9a-f]{32}', previous.name)
                    and previous.is_dir() and not previous.is_symlink()):
                shutil.rmtree(previous)
        return True
