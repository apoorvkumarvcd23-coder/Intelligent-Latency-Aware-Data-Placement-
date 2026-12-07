from pathlib import Path

from common.contracts import load_config
from scripts.bench_mllib import WARMUP, compare_policies


def test_evaluation_scores_the_prior_forecast_and_retains_baseline_losses():
    cfg = load_config(Path(__file__).resolve().parents[1] / 'config/core-demo.yaml')
    first, second = 'ds_0001', 'ds_0002'
    batches = [[]] * WARMUP + [[{'dataset_id': second}], [{'dataset_id': first}]]
    observed = [(None, None, {first: 10})] * WARMUP + [(None, None, {second: 10})]
    forecast = {WARMUP - 1: {second: 10}, WARMUP: {first: 10}}
    result = compare_policies(batches, observed, forecast, 1, [first, second], cfg)
    assert result['mllib']['hits'] == 2 and result['mllib']['promotions'] == 2
    assert result['fixed']['hits'] == 1 and result['fixed']['promotions'] == 0
    assert result['ema']['hits'] == result['lru']['hits'] == 0
    assert result['mllib']['modelled_access_ms'] == cfg['edge']['latency_ms']
    assert result['lru']['modelled_access_ms'] == cfg['cloud']['latency_ms']
