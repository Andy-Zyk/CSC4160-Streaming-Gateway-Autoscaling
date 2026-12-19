import asyncio
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from experiments import console
from src import control


async def test_cleanup_signals_only_the_active_study_and_waits(monkeypatch):
    panel = console.Panel()
    panel.state.update(run="demo-abc", preset="burst", status="Running")
    stop = asyncio.Event()

    async def launch(*cmd):
        assert cmd == (*console.RUNNER, "touch", "/tmp/demo-abc.stop")
        stop.set()
        return SimpleNamespace(wait=AsyncMock(return_value=0), returncode=0)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", launch)
    panel.job = asyncio.create_task(stop.wait())
    await asyncio.wait_for(panel.finish(None), timeout=1)
    assert stop.is_set() and panel.job.done()


async def test_cancelled_panel_reaps_the_local_client(monkeypatch, tmp_path):
    panel = console.Panel()
    panel.state.update(run="demo-abc", preset="burst", seed=4700, status="Starting")
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-c", "import time; time.sleep(30)", stdout=asyncio.subprocess.PIPE
    )
    stop = AsyncMock(return_value=True)
    monkeypatch.setattr(console, "stop_arrivals", stop)
    launch = AsyncMock(return_value=proc)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", launch)
    monkeypatch.setattr(console, "ROOT", tmp_path)
    job = asyncio.create_task(panel.run())
    try:
        await asyncio.sleep(0)
        assert launch.await_count == 1
        job.cancel()
        with pytest.raises(asyncio.CancelledError):
            await job
        stop.assert_awaited_once_with("demo-abc")
        assert proc.returncode is not None
        assert panel.state["status"] == "Interrupted"
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


async def test_equal_clock_samples_skip_cpu_rate(monkeypatch):
    state = dict(cpu_seconds=1, outstanding=1, active=1, peak_rss_kib=128,
                 upstream=.04, gap=.04, queue=0, throttled=0)
    pool = SimpleNamespace(pods=AsyncMock(return_value=({"pod": "url"}, 1)),
                           scale=AsyncMock(return_value=1), metrics=AsyncMock(return_value=state))
    monkeypatch.setattr(control, "time", SimpleNamespace(monotonic=lambda: 2.0))
    monkeypatch.setattr(control, "asyncio", SimpleNamespace(gather=asyncio.gather, sleep=AsyncMock()))
    samples = control.watch(pool, "one", 1)
    await anext(samples)
    _, sample = await anext(samples)
    await samples.aclose()
    assert sample["cpu"] == 0


async def test_prometheus_expose_skips_bool_and_nonfinite_and_escapes_labels(monkeypatch):
    monkeypatch.setattr(
        control,
        "LIVE",
        {
            'lane"1': {
                "ready": 2,
                "cpu": 0.25,
                "final": True,
                "bad": float("nan"),
                "inf": float("inf"),
                "reason": 'probe "x"\nnext',
            }
        },
    )
    response = await control.expose(None)
    text = response.text
    assert 'lab_ready{lane="lane\\"1"} 2' in text
    assert 'lab_cpu{lane="lane\\"1"} 0.25' in text
    assert "lab_final" not in text
    assert "lab_bad" not in text and "lab_inf" not in text
    assert 'lab_action{lane="lane\\"1",reason="probe \\"x\\"\\nnext"} 1' in text
