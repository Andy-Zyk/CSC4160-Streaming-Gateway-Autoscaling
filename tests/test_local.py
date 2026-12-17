import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from experiments.evaluate import evaluate
from experiments.local import LocalPool, run
from src.control import watch


async def test_confirmed_controller_requires_every_enabled_gateway():
    pool = LocalPool(None, ['a', 'b', 'c', 'd'])
    await pool.scale('confirmed', 2)
    state = dict(cpu_seconds=0, active=4, outstanding=8, peak_rss_kib=100,
                 upstream=.24, queue=.1, gap=.05, fresh_count=2,
                 fresh_max=.04, throttled=0)
    for second, reason, count in [(None, 'observe', 2),
                                  (dict(state, fresh_max=.25), 'hold', 2),
                                  (dict(state, throttled=1), 'hold', 2),
                                  (state, 'recovered', 4)]:
        pool.metrics = AsyncMock(side_effect=[state, second])
        samples = watch(pool, 'confirmed', time.monotonic())
        _, sample = await anext(samples)
        await samples.aclose()
        assert sample['reason'] == reason
        assert await pool.scale('confirmed') == count
    assert len((await pool.pods('confirmed'))[0]) == 4
    with pytest.raises(ValueError):
        await pool.scale('confirmed', 5)


async def test_loopback_refuses_duplicate_or_existing_experiments(tmp_path):
    args = SimpleNamespace(lanes=['adaptive'], scenarios=['mixed'], seeds=[42, 42],
                           output=tmp_path / 'run')
    with pytest.raises(ValueError):
        await run(args)
    assert not args.output.exists()
    args.seeds = [42]
    args.output.mkdir()
    with pytest.raises(FileExistsError):
        await run(args)


def test_paired_analysis_rejects_missing_or_duplicate_seeds(tmp_path):
    with pytest.raises(ValueError):
        evaluate(tmp_path, [42, 42], ['mixed'], ['guard'])
    with pytest.raises(FileNotFoundError):
        evaluate(tmp_path, [42], ['persistent'], ['confirmed'])
