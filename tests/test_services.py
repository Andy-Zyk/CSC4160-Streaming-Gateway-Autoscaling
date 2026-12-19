import asyncio
import json

import pytest
from aiohttp import ClientSession
from aiohttp.test_utils import TestServer

from services import make_gateway, make_upstream


@pytest.mark.asyncio
async def test_stream_relay_preserves_content_and_stage_order():
    rows = []
    async with TestServer(make_upstream(first_delay=.02, gap=.01)) as upstream:
        async with TestServer(make_gateway(str(upstream.make_url('/')), records=rows)) as gateway:
            async with ClientSession() as client:
                async with client.get(gateway.make_url('/stream?rid=check')) as response:
                    body = await response.text()
                    assert response.status == 200
                    assert [json.loads(line[6:])['index'] for line in body.splitlines()
                            if line.startswith('data: ') and 'index' in line] == [0, 1, 2, 3, 4]
                    assert 'event: done' in body
            await asyncio.sleep(.02)
    assert len(rows) == 1
    row = rows[0]
    assert row['outcome'] == 'success'
    assert 0 <= row['queue_s'] < .05
    assert .015 <= row['upstream_first_s'] < .3
    assert row['service_s'] >= row['upstream_first_s'] + .03


@pytest.mark.asyncio
async def test_admission_rejects_and_disconnect_releases_capacity():
    rows = []
    async with TestServer(make_upstream(first_delay=.5, gap=.01)) as upstream:
        async with TestServer(make_gateway(str(upstream.make_url('/')), active_limit=1,
                                           queue_limit=0, records=rows)) as gateway:
            async with ClientSession() as client:
                task = asyncio.create_task(client.get(gateway.make_url('/stream?rid=cancel')))
                for _ in range(100):
                    async with client.get(gateway.make_url('/metrics')) as response:
                        if (await response.json())['active'] == 1:
                            break
                    await asyncio.sleep(.005)
                async with client.get(gateway.make_url('/stream?rid=reject')) as response:
                    assert response.status == 503
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                for _ in range(100):
                    async with client.get(gateway.make_url('/metrics')) as response:
                        metrics = await response.json()
                    if metrics['outstanding'] == 0:
                        break
                    await asyncio.sleep(.01)
                assert metrics['active'] == 0
                assert metrics['outstanding'] == 0
    assert {r['outcome'] for r in rows} == {'cancelled', 'rejected'}


@pytest.mark.asyncio
async def test_upstream_cap_serializes_first_content():
    async with TestServer(make_upstream(capacity=1, first_delay=.05, gap=.01)) as upstream:
        async with ClientSession() as client:
            async def read():
                async with client.get(upstream.make_url('/stream')) as response:
                    await response.read()
            start = asyncio.get_running_loop().time()
            await asyncio.gather(read(), read())
            assert asyncio.get_running_loop().time() - start >= .17


@pytest.mark.asyncio
async def test_unreachable_upstream_is_502_and_not_logged_as_client_cancellation():
    rows = []
    async with TestServer(make_gateway('http://127.0.0.1:1', records=rows)) as gateway:
        async with ClientSession() as client:
            async with client.get(gateway.make_url('/stream?rid=unreachable')) as response:
                assert response.status == 502
    assert rows[0]['outcome'] == 'ClientConnectorError'


async def test_profile_change_and_stage_observations():
    async with TestServer(make_upstream()) as upstream:
        async with TestServer(make_gateway(str(upstream.make_url('/')))) as gateway:
            async with ClientSession() as client:
                async with client.post(upstream.make_url('/profile/limited')) as response:
                    assert response.status == 200
                async with client.get(gateway.make_url('/stream')) as response:
                    assert 'event: done' in await response.text()
                async with client.get(gateway.make_url('/metrics')) as response:
                    metrics = await response.json()
                    assert metrics['upstream'] >= .22
                    assert metrics['gap'] >= .04
                    assert metrics['completed'] == 1
                    assert metrics['fresh_count'] == 1
                    assert metrics['fresh_max'] == metrics['upstream']
                async with client.get(gateway.make_url('/prometheus')) as response:
                    assert 'gateway_outstanding 0' in await response.text()


async def test_first_content_visible_before_completion_and_expires():
    async with TestServer(make_upstream(first_delay=.01, gap=.3)) as upstream:
        async with TestServer(make_gateway(str(upstream.make_url('/')))) as gateway:
            async with ClientSession() as client:
                async with client.get(gateway.make_url('/stream')) as stream:
                    assert b'index' in await stream.content.readline()
                    async with client.get(gateway.make_url('/metrics')) as response:
                        snapshot = await response.json()
                    assert snapshot['fresh_count'] == 1
                    assert snapshot['completed'] == 0
                    await stream.read()
                async with client.get(gateway.make_url('/metrics')) as response:
                    snapshot = await response.json()
                assert snapshot['fresh_count'] == 0
                assert snapshot['fresh_max'] == 0


async def test_persistent_log_writer_and_prometheus_filtering(tmp_path):
    up_log = tmp_path / 'upstream.jsonl'
    gw_log = tmp_path / 'gateway.jsonl'
    async with TestServer(make_upstream(first_delay=.01, gap=.005, log=up_log)) as upstream:
        async with TestServer(make_gateway(str(upstream.make_url('/')), log=gw_log)) as gateway:
            async with ClientSession() as client:
                for i in range(2):
                    async with client.get(gateway.make_url(f'/stream?rid=log-{i}')) as response:
                        assert 'event: done' in await response.text()
                async with client.get(gateway.make_url('/prometheus')) as response:
                    text = await response.text()
                    assert 'gateway_completed 2' in text
                    assert 'True' not in text and 'False' not in text and 'nan' not in text.lower()
    for path in (up_log, gw_log):
        rows = [json.loads(line) for line in path.read_text(encoding='utf-8').splitlines()]
        assert [r['rid'] for r in rows] == ['log-0', 'log-1']
        assert all(r['outcome'] == 'success' for r in rows)
