"""Loopback-only live control panel for the dedicated local K3s study runner."""

import asyncio
import hashlib
import json
import secrets
import time
from contextlib import suppress
from pathlib import Path

from aiohttp import web

from experiments.evaluate import read, timely
from src.study import BLOCKS, FIXED

ROOT = Path(__file__).resolve().parents[1]
PRESETS = ("burst", "recovery", "limited", "drain")
RECORDINGS = ROOT / "deliverables" / "integrated" / "recordings"
DOCKER = ("docker", "exec")
KUBECTL = ("csc4160-lab", "kubectl", "-n", "queue-study", "exec")
RUNNER = (*DOCKER, *KUBECTL, "deploy/runner", "--")
ORIGIN = "http://127.0.0.1:14163"


def outcome(data):
    events = data["events"]
    if data["preset"] == "drain":
        last = events[-1] if events else {}
        expected = {
            "accepted": 40,
            "successful": 40,
            "exiting_pod_success": 20,
            "replicas_before": 2,
            "replicas_after": 1,
        }
        return "Complete" if expected.items() <= last.items() else "Incomplete"
    finals = [e for e in events if e.get("final")]
    if len(finals) != len(FIXED) or {e["lane"] for e in finals} != {
        c.lane for c in FIXED
    }:
        return "Incomplete"
    return "Stopped" if any(e["stopped"] for e in finals) else "Complete"


def replay(preset):
    if preset == "drain":
        rows = (RECORDINGS / "drain.jsonl").read_text().splitlines()
        data = {
            "run": "video-drain",
            "preset": preset,
            "events": [json.loads(r) for r in rows],
        }
    else:
        if preset not in ("limited", "recovery"):
            raise web.HTTPNotFound()
        folder = RECORDINGS / preset
        manifest = json.loads((folder / "manifest.json").read_text())
        events = []
        index = json.loads((folder / "checksums.json").read_text())
        for name, digest in index.items():
            path = folder / name
            with path.open("rb") as stream:
                if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
                    raise ValueError(f"Changed recording: {name}")
            trial = read(path)
            rows = trial["rows"]
            lane = trial["lane"]
            first = {}
            for r in rows:
                if r["pod"] is not None:
                    first[r["pod"]] = min(
                        first.get(r["pod"], float("inf")), r["assigned_s"]
                    )
            for s in trial["samples"]:
                used = {p: t for p, t in first.items() if t <= s["t"]}
                events.append(dict(s, lane=lane, first_use_s=used))
            events.append(
                {
                    "t": trial["elapsed_s"],
                    "lane": lane,
                    "final": True,
                    "stopped": False,
                    "offered": len(rows),
                    "completed": sum(r["outcome"] == "success" for r in rows),
                    "timely": sum(map(timely, rows)),
                    "rejected": sum(r["outcome"] == "queue_full" for r in rows),
                }
            )
        data = {
            "run": manifest["run_id"],
            "preset": preset,
            "seed": manifest["seeds"][0],
            "records": index,
            "events": sorted(events, key=lambda e: e["t"]),
        }
    return dict(data, status=outcome(data))


async def reap(proc):
    if proc is None or proc.returncode is not None:
        return
    with suppress(ProcessLookupError):
        proc.terminate()
    try:
        async with asyncio.timeout(2):
            await proc.communicate()
    except TimeoutError:
        with suppress(ProcessLookupError):
            proc.kill()
        await proc.communicate()


async def stop_arrivals(run):
    proc = None
    try:
        async with asyncio.timeout(5):
            proc = await asyncio.create_subprocess_exec(*RUNNER, "touch", f"/tmp/{run}.stop")
            return await proc.wait() == 0
    except OSError:
        return False
    finally:
        await reap(proc)


class Panel:
    def __init__(self):
        self.state = {"status": "Idle", "events": []}
        self.version = 0
        self.job = None

    async def run(self):
        data = self.state
        command = [
            *RUNNER,
            "python",
            "-m",
            "src.study",
            data["preset"],
            "--live",
            "--seeds",
            str(data["seed"]),
            "--output",
            "/tmp/" + data["run"],
        ]
        drain = data["preset"] == "drain"
        if drain:
            command = [
                *DOCKER,
                "-i",
                *KUBECTL,
                "-i",
                "deploy/runner",
                "--",
                "python",
                "-u",
                "-",
                "--study",
            ]
        proc = None
        try:
            proc = await asyncio.create_subprocess_exec(
                *command,
                stdout=asyncio.subprocess.PIPE,
                stdin=asyncio.subprocess.PIPE if drain else None,
                limit=1024 * 1024,
            )
            if drain:
                proc.stdin.write(Path(__file__).with_name("drain.py").read_bytes())
                await proc.stdin.drain()
                proc.stdin.close()
            async for line in proc.stdout:
                if not line.startswith(b"{"):
                    continue
                sample = json.loads(line)
                if data["status"] == "Starting":
                    data["status"] = "Running"
                data["events"].append(sample)
                data["last"] = time.time()
                self.version += 1
            if await proc.wait():
                data["status"] = "Failed"
            else:
                data["status"] = outcome(data)
                if not drain and data["status"] == "Complete":
                    scenario, cases = BLOCKS[data["preset"]][0]
                    data["runner_files"] = [
                        f"{data['run']}/{scenario}-{data['seed']}-{case.lane}.json.gz"
                        for case in cases
                    ]
        except asyncio.CancelledError:
            data["status"] = "Interrupted"
            raise
        except (OSError, ValueError):
            data["status"] = "Failed"
        finally:
            if proc is not None and proc.returncode is None:
                if not drain:
                    await stop_arrivals(data["run"])
                await reap(proc)
            self.version += 1
            if data.get("run"):
                directory = ROOT / "results" / "console"
                directory.mkdir(exist_ok=True, parents=True)
                target = directory / (data["run"] + ".json")
                tmp = target.with_suffix(".tmp")
                tmp.write_text(json.dumps(data, allow_nan=False), encoding="utf-8")
                tmp.replace(target)

    async def control(self, request):
        if (
            request.headers.get("Origin") != ORIGIN
            or request.headers.get("X-Study") != "local"
        ):
            raise web.HTTPForbidden()
        action = request.match_info["action"]
        running = self.job and not self.job.done()
        if action == "stop":
            if not running or self.state["preset"] == "drain":
                raise web.HTTPConflict()
            job = self.job
            if not await stop_arrivals(self.state["run"]):
                raise web.HTTPServiceUnavailable()
            if job is self.job and not job.done():
                self.state["status"] = "Draining"
        elif action in PRESETS:
            if running:
                raise web.HTTPConflict()
            self.state = {
                "run": "demo-" + secrets.token_hex(6),
                "preset": action,
                "seed": None if action == "drain" else 4700,
                "last": time.time(),
                "status": "Starting",
                "events": [],
            }
            self.job = asyncio.create_task(self.run())
        else:
            raise web.HTTPBadRequest()
        self.version += 1
        return web.json_response({"status": self.state["status"]})

    async def feed(self, request):
        response = web.StreamResponse(
            headers={"Content-Type": "text/event-stream", "Cache-Control": "no-store"}
        )
        await response.prepare(request)
        sent = -1
        cursor = 0
        run = None
        try:
            while True:
                if sent != self.version:
                    sent = self.version
                    if run != self.state.get("run"):
                        run = self.state.get("run")
                        cursor = 0
                    event = dict(self.state, events=self.state["events"][cursor:])
                    cursor = len(self.state["events"])
                    await response.write(
                        ("data: " + json.dumps(event, allow_nan=False) + "\n\n").encode()
                    )
                await asyncio.sleep(0.25)
                if not request.transport or request.transport.is_closing():
                    break
        except ConnectionError:
            pass
        return response

    async def download(self, request):
        return web.json_response(
            self.state,
            dumps=lambda value: json.dumps(value, allow_nan=False),
            headers={"Content-Disposition": 'attachment; filename="study-events.json"'},
        )

    async def finish(self, app):
        if self.job is None:
            return
        if (not self.job.done() and self.state["preset"] != "drain"
                and self.state["status"] != "Draining"):
            if await stop_arrivals(self.state["run"]) and not self.job.done():
                self.state["status"] = "Draining"
        # Allow for the readiness deadline and the final accepted streams.
        await asyncio.wait_for(self.job, timeout=120)


@web.middleware
async def local(request, handler):
    if request.host != ORIGIN.split("//")[1]:
        raise web.HTTPForbidden()
    return await handler(request)


def application():
    panel = Panel()
    app = web.Application(middlewares=[local], client_max_size=1024)

    async def home(request):
        return web.FileResponse(Path(__file__).with_name("console.html"))

    async def recording(request):
        return web.json_response(
            await asyncio.to_thread(replay, request.match_info["preset"])
        )

    app.router.add_get("/", home)
    app.router.add_get("/events", panel.feed)
    app.router.add_get("/download", panel.download)
    app.router.add_get("/recordings/{preset}", recording)
    app.router.add_post("/control/{action}", panel.control)
    app.on_cleanup.append(panel.finish)
    return app


if __name__ == "__main__":
    web.run_app(application(), host="127.0.0.1", port=14163, shutdown_timeout=2)
