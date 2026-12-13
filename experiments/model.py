"""Loopback chat validation. Only generated workload identifiers and timings are saved."""

import argparse
import asyncio
import hashlib
import json
import random
import time
from contextlib import AsyncExitStack
from itertools import pairwise
from pathlib import Path
from statistics import mean

from aiohttp import ClientError, ClientSession, ClientTimeout
from aiohttp.test_utils import TestServer

from experiments.analyze import percentile
from src.chat_stream import ChatStream
from src.services import make_gateway

ALIAS = "csc4160-qwen"
SEEDS = tuple(range(5201, 5206))
REPEAT = tuple(range(5301, 5304))
MIXES = ("short", "long", "mixed")
WEIGHTS = "74a4da8c9fdbcd15bd1f6d01d621410d31c6fc00986f5eb687824e7b93d7a9db"


def schedule(seed, mix):
    rng = random.Random(seed)
    types = [mix] * 8 if mix != "mixed" else ["short", "long"] * 4
    rng.shuffle(types)
    return [(i, round((i + rng.random() * 0.5) * 0.01, 6), kind) for i, kind in enumerate(types)]


def payload(seed, rid, kind):
    prompt = (
        f"Only give the integer result of {seed} plus {rid}. No explanation."
        if kind == "short"
        else f"Write a detailed 400-word introduction to cloud systems for student {seed}-{rid}."
    )
    return {
        "model": ALIAS,
        "messages": [{"role": "user", "content": prompt}],
        "stream": True,
        "stream_options": {"include_usage": True},
        "temperature": 0,
        "seed": seed + rid,
        "cache_prompt": False,
        "max_tokens": 16 if kind == "short" else 128,
    }


async def request(session, url, seed, rid, kind):
    started = time.monotonic()
    chat = ChatStream()
    times = []
    error = None
    try:
        async with session.post(
            url + "/v1/chat/completions", params={"rid": str(rid)}, json=payload(seed, rid, kind)
        ) as r:
            if r.status != 200 or r.content_type != "text/event-stream":
                error = f"http_{r.status}_or_content_type"
            else:
                async for line in r.content:
                    if chat.feed(line):
                        times.append(time.monotonic() - started)
    except (ClientError, ValueError, TimeoutError) as exc:
        error = type(exc).__name__
    row = chat.summary()
    if error:
        row["outcome"] = error
    return dict(
        rid=rid,
        kind=kind,
        first_s=times[0] if times else None,
        max_gap_s=max((b - a for a, b in pairwise(times)), default=None),
        duration_s=time.monotonic() - started,
        **row,
    )


async def trial(client, base, seed, mix, replicas):
    logs = []
    async with AsyncExitStack() as stack:
        urls = []
        for _ in range(replicas):
            gateway = await stack.enter_async_context(
                TestServer(make_gateway(base, model=ALIAS, records=logs), handler_cancellation=True)
            )
            urls.append(str(gateway.make_url("/")).rstrip("/"))
        plan = schedule(seed, mix)
        origin = time.monotonic()

        async def issue(rid, offset, kind):
            await asyncio.sleep(max(0, origin + offset - time.monotonic()))
            lag = time.monotonic() - origin - offset
            row = await request(client, urls[rid % replicas], seed, rid, kind)
            return dict(scheduled_s=offset, lag_s=lag, gateway=rid % replicas, **row)

        rows = await asyncio.gather(*(issue(*entry) for entry in plan))
        elapsed = time.monotonic() - origin
    log = {int(e["rid"]): e for e in logs}
    if len(log) != len(rows) or len(logs) != len(rows):
        raise ValueError("Unmatched gateway lifecycle records")
    for row in rows:
        event = log[row["rid"]]
        row.update(
            queue_s=event["queue_s"],
            upstream_first_s=event["upstream_first_s"],
            relay_outcome=event["outcome"],
        )
    return {"seed": seed, "mix": mix, "replicas": replicas, "elapsed_s": elapsed, "rows": rows}


async def benchmark(out, port, model_path, server_build, hardware, repeat=False):
    with model_path.open("rb") as weights:
        digest = hashlib.file_digest(weights, "sha256").hexdigest()
    if digest != WEIGHTS:
        raise ValueError("Unexpected Qwen weights")
    out.mkdir(parents=True, exist_ok=False)
    base = f"http://127.0.0.1:{port}"
    async with ClientSession(timeout=ClientTimeout(total=25)) as session:
        async with session.get(base + "/v1/models") as response:
            response.raise_for_status()
            if ALIAS not in [r["id"] for r in (await response.json())["data"]]:
                raise ValueError("This experiment requires the dedicated local model alias")
        for kind in MIXES[:2]:
            warm = await request(session, base, 5200, 0, kind)
            if warm["outcome"] != "success":
                raise RuntimeError(f"Warm-up failed: {warm['outcome']}")
        runs = []
        if repeat:
            for n in (1, 2):
                warm = await trial(session, base, 5300, "long", n)
                if any(r["outcome"] != "success" for r in warm["rows"]):
                    raise RuntimeError("Concurrent warm-up failed")
        for seed in REPEAT if repeat else SEEDS:
            choices = [(kind, n) for kind in MIXES for n in (1, 2)]
            random.Random(seed).shuffle(choices)
            for kind, n in choices:
                result = await trial(session, base, seed, kind, n)
                runs.append(result)
                print(seed, kind, n, round(result["elapsed_s"], 3), flush=True)
        raw = {
            "model": "Qwen2.5-0.5B-Instruct Q4_K_M",
            "sha256": WEIGHTS,
            "engine": server_build,
            "hardware": hardware,
            "slots": 4,
            "context": 8192,
            "runs": runs,
            "concurrent_warmup": repeat,
        }
        (out / "trials.json").write_text(json.dumps(raw, indent=2, allow_nan=False) + "\n")
        summary = evaluate(raw)
        (out / "summary.json").write_text(json.dumps(summary, indent=2, allow_nan=False) + "\n")


def evaluate(raw):
    seeds = REPEAT if raw.get("concurrent_warmup") else SEEDS
    expected = {(s, k, n) for s in seeds for k in MIXES for n in (1, 2)}
    if raw["sha256"] != WEIGHTS or raw["slots"] != 4 or raw["context"] != 8192:
        raise ValueError("Model mismatch")
    for trial_row in raw["runs"]:
        seed, kind, n = key = (trial_row["seed"], trial_row["mix"], trial_row["replicas"])
        if key not in expected:
            raise ValueError("Duplicate or unexpected trial")
        expected.remove(key)
        rows = trial_row["rows"]
        if [(r["rid"], r["scheduled_s"], r["kind"]) for r in rows] != schedule(seed, kind):
            raise ValueError("Unpaired model requests")
        for r in rows:
            if r["duration_s"] < 0 or r["queue_s"] is None or r["queue_s"] < 0:
                raise ValueError("Invalid timing")
            if r["gateway"] != r["rid"] % n:
                raise ValueError("Wrong gateway assignment")
            if r["outcome"] == "success" and (
                type(r["prompt_tokens"]) is not int
                or type(r["completion_tokens"]) is not int
                or r["first_s"] is None
            ):
                raise ValueError("Missing completion or usage")
            limit = payload(seed, r["rid"], r["kind"])["max_tokens"]
            if r["outcome"] == "success" and not (
                r["done"]
                and r["finish"] in ("stop", "length")
                and r["relay_outcome"] == "success"
                and r["content_events"] > 0
                and 0 < r["first_s"] <= r["duration_s"]
                and r["prompt_tokens"] > 0
                and 0 < r["completion_tokens"] <= limit
            ):
                raise ValueError("Invalid streamed completion")
    if expected:
        raise ValueError("Missing model trials")
    data = {}
    for kind in MIXES:
        for n in (1, 2):
            trials = [r for r in raw["runs"] if r["mix"] == kind and r["replicas"] == n]
            rows = [r for t in trials for r in t["rows"]]
            ok = [r for r in rows if r["outcome"] == "success"]
            data[f"{kind}-{n}"] = {
                "offered": len(rows),
                "delivered": len(ok),
                "natural_stops": sum(r["finish"] == "stop" for r in ok),
                "length_stops": sum(r["finish"] == "length" for r in ok),
                "timely_fraction": sum(r["first_s"] <= 0.5 for r in ok) / len(rows),
                "first_ms_p50": percentile([1000 * r["first_s"] for r in ok], 50),
                "first_ms_p95": percentile([1000 * r["first_s"] for r in ok], 95),
                "duration_ms_p95": percentile([1000 * r["duration_s"] for r in ok], 95),
                "queue_ms_p95": percentile([1000 * r["queue_s"] for r in ok], 95),
                "prompt_tokens": sum(r["prompt_tokens"] for r in ok),
                "generated_tokens": sum(r["completion_tokens"] for r in ok),
                "content_events": sum(r["content_events"] for r in ok),
                "prompt_chars": sum(
                    len(payload(t["seed"], r["rid"], r["kind"])["messages"][0]["content"])
                    for t in trials
                    for r in t["rows"]
                ),
                "failed": len(rows) - len(ok),
                "different_counts": sum(r["content_events"] != r["completion_tokens"] for r in ok),
                "timely": sum(r["first_s"] <= 0.5 for r in ok),
                "timely_by_seed": {
                    str(t["seed"]): sum(
                        r["outcome"] == "success" and r["first_s"] <= 0.5 for r in t["rows"]
                    )
                    for t in trials
                },
                "upstream_ms_p95": percentile([1000 * r["upstream_first_s"] for r in ok], 95),
                "token_rate": mean(
                    sum(r["completion_tokens"] for r in t["rows"] if r["outcome"] == "success")
                    / t["elapsed_s"]
                    for t in trials
                ),
            }
    return data


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("output", type=Path)
    p.add_argument("--weights", required=True, type=Path)
    p.add_argument("--port", type=int, default=18162)
    p.add_argument("--server-build", required=True)
    p.add_argument("--hardware", required=True)
    p.add_argument("--repeat", action="store_true", help="Run the independent warm follow-up")
    a = p.parse_args()
    asyncio.run(benchmark(a.output, a.port, a.weights, a.server_build, a.hardware, a.repeat))
