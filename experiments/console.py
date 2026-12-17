"""Loopback-only live control panel for the dedicated local K3s study runner."""

import asyncio
import json
import secrets
import time
from contextlib import suppress
from pathlib import Path

from aiohttp import web

ROOT = Path(__file__).resolve().parents[1]
PRESETS = ("burst", "recovery", "limited")
RUNNER = (
    "docker",
    "exec",
    "csc4160-lab",
    "kubectl",
    "-n",
    "queue-study",
    "exec",
    "deploy/runner",
    "--",
)
ORIGIN = "http://127.0.0.1:14163"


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
        proc = None
        try:
            proc = await asyncio.create_subprocess_exec(*command, stdout=asyncio.subprocess.PIPE)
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
                finals = [r for r in data["events"] if r.get("final")]
                if len(finals) != 4:
                    data["status"] = "Incomplete"
                else:
                    data["status"] = "Stopped" if any(r["stopped"] for r in finals) else "Complete"
        except asyncio.CancelledError:
            data["status"] = "Interrupted"
            raise
        except (OSError, ValueError):
            data["status"] = "Failed"
        finally:
            if proc is not None and proc.returncode is None:
                await stop_arrivals(data["run"])
                await reap(proc)
            self.version += 1
            directory = ROOT / "results" / "console"
            directory.mkdir(exist_ok=True, parents=True)
            (directory / (data["run"] + ".json")).write_text(json.dumps(data, allow_nan=False))

    async def control(self, request):
        if request.headers.get("Origin") != ORIGIN or request.headers.get("X-Study") != "local":
            raise web.HTTPForbidden()
        action = request.match_info["action"]
        running = self.job and not self.job.done()
        if action == "stop":
            if not running:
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
                "seed": 4700,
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
                    await response.write(("data: " + json.dumps(event) + "\n\n").encode())
                await asyncio.sleep(0.25)
                if not request.transport or request.transport.is_closing():
                    break
        except ConnectionError:
            pass
        return response

    async def download(self, request):
        return web.json_response(
            self.state, headers={"Content-Disposition": 'attachment; filename="study-events.json"'}
        )

    async def finish(self, app):
        if self.job is None:
            return
        if not self.job.done() and self.state["status"] != "Draining":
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

    app.router.add_get("/", home)
    app.router.add_get("/events", panel.feed)
    app.router.add_get("/download", panel.download)
    app.router.add_post("/control/{action}", panel.control)
    app.on_cleanup.append(panel.finish)
    return app


if __name__ == "__main__":
    web.run_app(application(), host="127.0.0.1", port=14163, shutdown_timeout=2)
