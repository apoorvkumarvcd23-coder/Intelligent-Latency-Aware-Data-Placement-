import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from common.contracts import load_config
from model_checkpoint import ModelCheckpoint


def test_failed_write_preserves_the_published_checkpoint(tmp_path):
    root = Path(__file__).resolve().parents[1]
    checkpoint = ModelCheckpoint(tmp_path, load_config(root / 'config/core-demo.yaml'), '3.5.1')

    class Writer:
        def __init__(self):
            self.fail = False

        def save(self, path):
            Path(path).mkdir()
            if self.fail:
                raise OSError('synthetic partial save')
            (Path(path) / 'fixture').write_text('completed', encoding='utf-8')

    writer = Writer()
    predictor = SimpleNamespace(ready=lambda: True, last_train_size=20,
                                model=SimpleNamespace(write=lambda: writer))
    assert checkpoint.publish(predictor)
    pointer = tmp_path / 'current.json'
    before = pointer.read_bytes()
    generation = json.loads(before)['generation']
    unrelated = tmp_path / 'keep.txt'
    unrelated.touch()
    writer.fail = True
    with pytest.raises(OSError, match='partial save'):
        checkpoint.publish(predictor)
    assert pointer.read_bytes() == before
    assert (tmp_path / generation / 'fixture').read_text(encoding='utf-8') == 'completed'
    writer.fail = False
    assert checkpoint.publish(predictor)
    assert not (tmp_path / generation).exists() and unrelated.is_file()
