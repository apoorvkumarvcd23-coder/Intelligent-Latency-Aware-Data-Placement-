from placement import PlacementEngine


class Store(dict):
    def put(self, key, value):
        self[key] = value

    def evict(self, key):
        del self[key]

    def read(self, key):
        return self[key]


def test_second_touch_resists_one_off_reads_and_adapts_to_reused_keys():
    config = {'edge': {'capacity': 2, 'latency_ms': 2}, 'cloud': {'latency_ms': 80},
              'placement': {'admission': 'second_touch'}}
    cloud = Store({f'ds_{i:04d}': bytes([i]) for i in range(1, 20)})
    edge = Store()
    engine = PlacementEngine(config, cloud, edge)
    hot = ['ds_0001', 'ds_0002']
    for key in hot * 2:
        assert engine.read(key) == (cloud[key], False)
    for i in range(3, 18):
        key = f'ds_{i:04d}'
        assert engine.read(key) == (cloud[key], False)
        assert set(edge) == set(hot)
    assert len(engine.admission.recent_misses) == 8
    assert engine.read(hot[0]) == (cloud[hot[0]], True)
    assert engine.read('ds_0017') == (cloud['ds_0017'], False)
    assert engine.read('ds_0017') == (cloud['ds_0017'], True)
    assert set(edge) == {hot[0], 'ds_0017'}
    assert engine.migration_bytes_total == 3
    assert engine.evictions_total == 1
