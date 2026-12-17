import json
from copy import deepcopy
from pathlib import Path

import pytest
from aiohttp import ClientSession, web
from aiohttp.test_utils import TestServer

from experiments.model import ALIAS, evaluate, request, schedule
from src.chat_stream import ChatStream
from src.services import make_gateway


def event(delta=None, finish=None):
    return {"choices": [{"index": 0, "delta": delta or {}, "finish_reason": finish}]}


def usage():
    return {
        "choices": [],
        "usage": {"prompt_tokens": 8, "completion_tokens": 4, "total_tokens": 12},
    }


def feed(chat, data):
    value = data if isinstance(data, bytes) else json.dumps(data).encode()
    assert not chat.feed(b"data: " + value + b"\r\n")
    return chat.feed(b"\r\n")


@pytest.mark.parametrize("reason", ["stop", "length"])
def test_stream_counts_text_events_not_tokens(reason):
    chat = ChatStream()
    assert not chat.feed(b": heartbeat\n")
    assert not feed(chat, event({"role": "assistant", "content": None}))
    assert not feed(chat, event({"content": ""}))
    assert feed(chat, event({"content": "你好!"}))
    assert not feed(chat, event(finish=reason))
    assert not feed(chat, usage())
    assert chat.summary()["outcome"] == "incomplete"
    assert not feed(chat, b"[DONE]")
    assert chat.summary() == {
        "outcome": "success",
        "content_events": 1,
        "characters": 3,
        "finish": reason,
        "done": True,
        "prompt_tokens": 8,
        "completion_tokens": 4,
    }
    with pytest.raises(ValueError):
        feed(chat, b"[DONE]")


@pytest.mark.parametrize(
    "bad",
    [
        {"error": {"message": "bad upstream"}},
        {"choices": []},
        {"choices": [{"index": 1, "delta": {}}]},
        event({"content": 123}),
        {"choices": [], "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 999}},
        b"not JSON",
    ],
)
def test_invalid_event(bad):
    with pytest.raises(ValueError):
        feed(ChatStream(), bad)


def test_missing_finish_or_missing_content_is_incomplete():
    for item in [event(finish="stop"), event({"content": "abc"})]:
        parser = ChatStream()
        feed(parser, item)
        feed(parser, b"[DONE]")
        assert parser.summary()["outcome"] == "incomplete"


def test_multiline_event():
    chat = ChatStream()
    chat.feed(b'data: {"choices":\n')
    chat.feed(b'data: [{"index":0,"delta":{"content":"a"}}]}\n')
    assert chat.feed(b"\n")
    assert chat.summary()["completion_tokens"] is None


@pytest.mark.parametrize("finish", ["stop", "length"])
def test_usage_after_finish_may_have_an_empty_choice(finish):
    chat = ChatStream()
    assert feed(chat, event({"content": "hello"}, finish=finish))
    assert not feed(chat, dict(event(), usage=usage()["usage"]))
    assert not feed(chat, b"[DONE]")
    summary = chat.summary()
    assert summary["outcome"] == "success" and summary["finish"] == finish
    assert summary["content_events"] == 1 and summary["completion_tokens"] == 4


@pytest.mark.parametrize(
    "trailer",
    [
        event(),
        dict(event({"content": "late"}), usage=usage()["usage"]),
        dict(event(finish="stop"), usage=usage()["usage"]),
        dict(usage(), choices=[{"index": 1, "delta": {}, "finish_reason": None}]),
    ],
)
def test_post_finish_choice_must_only_report_usage(trailer):
    chat = ChatStream()
    feed(chat, event({"content": "hello"}, finish="stop"))
    with pytest.raises(ValueError):
        feed(chat, trailer)


@pytest.mark.parametrize("issue", ["none", "missing_done", "wrong_mime", "throttle"])
async def test_real_gateway_protocol(issue):
    async def provider(req):
        payload = await req.json()
        assert payload["stream"] and payload["stream_options"]["include_usage"]
        if issue == "throttle":
            return web.Response(status=429)
        if issue == "wrong_mime":
            return web.json_response({"error": "not an event stream"})
        response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
        await response.prepare(req)
        for item in [
            event({"role": "assistant"}),
            event({"content": "hello"}),
            event(finish="stop"),
            usage(),
        ]:
            data = ("data: " + json.dumps(item) + "\n\n").encode()
            await response.write(data[:3])
            await response.write(data[3:])
        if issue != "missing_done":
            await response.write(b"data: [DONE]\n\n")
        await response.write_eof()
        return response

    app = web.Application()
    app.router.add_post("/v1/chat/completions", provider)
    logs = []
    async with (
        TestServer(app) as provider_server,
        TestServer(
            make_gateway(str(provider_server.make_url("/")), model=ALIAS, records=logs)
        ) as gw,
        ClientSession() as client,
    ):
        row = await request(client, str(gw.make_url("")).rstrip("/"), 123, 0, "short")
        assert (row["outcome"] == "success") == (issue == "none")
        if issue == "none":
            assert row["completion_tokens"] == 4 and row["content_events"] == 1
            assert logs[0]["upstream_first_s"] > 0
        if issue == "throttle":
            assert logs[0]["outcome"] == "throttled"
        async with client.get(gw.make_url("/metrics")) as response:
            metrics = await response.json()
        assert metrics["active"] == metrics["outstanding"] == 0
        assert metrics["completed"] == (issue == "none")
        async with client.post(
            gw.make_url("/v1/chat/completions"), json={"model": "different"}
        ) as r:
            assert r.status == 400


@pytest.mark.parametrize("phase,n", [("model", 240), ("repeat", 144)])
def test_saved_model_trials(phase, n):
    path = Path(__file__).resolve().parents[1] / "results" / "p2" / phase
    raw = json.loads((path / "trials.json").read_text())
    stats = evaluate(raw)
    assert stats == json.loads((path / "summary.json").read_text())
    assert sum(r["offered"] for r in stats.values()) == n
    assert sum(r["content_events"] for r in stats.values()) != sum(
        r["generated_tokens"] for r in stats.values()
    )
    assert sorted(r[-1] for r in schedule(5201, "mixed")) == ["long"] * 4 + ["short"] * 4
    broken = deepcopy(raw)
    broken["runs"][0]["rows"][0]["scheduled_s"] += 1
    with pytest.raises(ValueError):
        evaluate(broken)
    with pytest.raises(ValueError):
        evaluate(dict(raw, runs=raw["runs"][:-1]))
