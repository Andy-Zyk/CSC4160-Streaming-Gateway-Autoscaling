"""Exercise real HTTP delivery, including clean HTTP EOF with an invalid SSE body."""

import asyncio

import pytest
from aiohttp import ClientSession, web
from aiohttp.test_utils import TestServer

from src.lab import stream
from src.services import make_gateway

CHUNKS = b"".join(b'data: {"index": %d}\n\n' % i for i in range(5))
DONE = b"event: done\ndata: {}\n\n"


@pytest.mark.parametrize(
    "body",
    [
        CHUNKS,
        DONE + CHUNKS,
        CHUNKS + DONE + DONE,
        CHUNKS + DONE.rstrip(),
        CHUNKS + DONE.replace(b"done", b"done-later"),
        CHUNKS + DONE + b'data: {"index": 5}\n\n',
        CHUNKS.replace(b": 0", b": false") + DONE,
        CHUNKS.replace(b": 1", b": 3") + DONE,
        CHUNKS.replace(b": 2", b": invalid") + DONE,
        CHUNKS.replace(b'{"index": 2}', b'["index"]') + DONE,
        CHUNKS + DONE.replace(b"{}", b'{"error": 1}'),
        b"data: " + b"x" * 4097 + b"\n\n" + CHUNKS + DONE,
        CHUNKS.replace(b": 2", b": \xff") + DONE,
        CHUNKS.replace(b": 1", b": 1.0") + DONE,
    ],
)
async def test_corrupt_stream_never_counts_as_completed(body):
    async def serve(request):
        return web.Response(body=body, content_type="text/event-stream")

    app = web.Application()
    app.router.add_get("/stream", serve)
    records = []
    async with (
        TestServer(app) as provider,
        TestServer(make_gateway(str(provider.make_url("/")), records=records)) as gw,
        ClientSession() as client,
    ):
        result = await stream(client, str(gw.make_url("")), "broken")
        async with client.get(gw.make_url("/metrics")) as response:
            metrics = await response.json()
    assert metrics["active"] == metrics["outstanding"] == metrics["completed"] == 0
    assert metrics["incomplete_4s"] == 1
    assert records[0]["outcome"] == result["outcome"] == "truncated"


async def test_split_frames_and_comments():
    async def serve(request):
        response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
        await response.prepare(request)
        body = b": ping\n\n" + CHUNKS.replace(b"data: ", b"data:") + DONE
        for line in body.replace(b"\n", b"\r\n").splitlines(keepends=True):
            await response.write(line[:2])
            await asyncio.sleep(0)
            await response.write(line[2:])
        return response

    app = web.Application()
    app.router.add_get("/stream", serve)
    records = []
    async with (
        TestServer(app) as provider,
        TestServer(make_gateway(str(provider.make_url("/")), records=records)) as gw,
        ClientSession() as client,
    ):
        details = {}
        result = await stream(client, str(gw.make_url("")), "split", details=details)
    assert result["outcome"] == records[0]["outcome"] == "success"
    assert details["chunks"] == list(range(5)) and details["end_event"]
    assert 0 < result["first_s"] <= result["duration_s"]


async def test_json_error_with_status_200_is_not_a_stream():
    async def serve(request):
        return web.json_response({"error": "no response"})

    app = web.Application()
    app.router.add_get("/stream", serve)
    records = []
    async with (
        TestServer(app) as provider,
        TestServer(make_gateway(str(provider.make_url("/")), records=records)) as gw,
        ClientSession() as client,
    ):
        result = await stream(client, str(gw.make_url("")), "wrong-type")
    assert result["outcome"] == "http_502"
    assert records[0]["outcome"] == "invalid_content_type"
