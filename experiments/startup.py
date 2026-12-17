"""Paired cold/warm scale-from-zero trials on disposable, isolated K3s nodes."""

import argparse
import json
import re
import subprocess
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

K3S = "rancher/k3s:v1.34.3-k3s1"


# Runs inside the upstream container. No credentials or Kubernetes API access.
CLIENT = """
import asyncio, json, sys, time
from aiohttp import ClientSession, ClientTimeout
from src.lab import stream
async def measure():
    async with ClientSession(timeout=ClientTimeout(total=2)) as session:
        print('armed', flush=True)
        input()
        origin = time.monotonic()
        async def request(i):
            await asyncio.sleep(max(0, origin + i/8 - time.monotonic()))
            sent = time.monotonic() - origin
            result = await stream(session, 'http://'+sys.argv[1]+':8080', str(i))
            return dict(rid=i, sent_s=sent, **result)
        rows = await asyncio.gather(*(request(i) for i in range(240)))
        print(json.dumps(rows))
asyncio.run(measure())
"""


def docker(*args, data=None, timeout=100):
    result = subprocess.run(
        ["docker", *args], input=data, capture_output=True, text=True, timeout=timeout, check=False
    )
    if result.returncode:
        raise RuntimeError(f"Docker {args[0]} failed: {result.stderr[-500:]}")
    return result.stdout.strip()


def start(stack, *args):
    # Only remove containers this invocation created, by their full Docker IDs.
    cid = docker("create", *args)
    if not re.fullmatch("[0-9a-f]{64}", cid):
        raise RuntimeError("Unexpected container ID")
    stack.callback(docker, "rm", "-fv", cid)
    return cid


def capture(k, upstream, address, cache, ref):
    images = k("get", "nodes", "-o", "json")
    cached = any(
        ref in i["names"] for i in json.loads(images)["items"][0]["status"].get("images", [])
    )
    with subprocess.Popen(
        ["docker", "exec", "-i", upstream, "python", "-u", "-c", CLIENT, address],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as client:
        if client.stdout.readline().strip() != "armed":
            raise RuntimeError("Load generator unavailable")
        begin = time.monotonic()
        client.stdin.write("go\n")
        client.stdin.flush()
        k("scale", "deploy/gateway", "--replicas=1")
        ack = time.monotonic() - begin
        k("rollout", "status", "deploy/gateway", "--timeout=80s")
        ready = time.monotonic() - begin
        output, _ = client.communicate(timeout=40)
        rows = json.loads(output)
    (pod,) = json.loads(k("get", "pod", "-l", "app=gateway", "-o", "json"))["items"]
    events = json.loads(
        k(
            "get",
            "events",
            "--field-selector",
            "involvedObject.name=" + pod["metadata"]["name"],
            "-o",
            "json",
        )
    )["items"]
    pulls = [e["message"] for e in events if e["reason"] == "Pulled"]
    if not pulls or not any(("already present" in msg) == (cache == "warm") for msg in pulls):
        raise RuntimeError(f"Cannot verify {cache} pull: {pulls}")
    conditions = {c["type"]: c["lastTransitionTime"] for c in pod["status"]["conditions"]}
    container = pod["status"]["containerStatuses"][0]
    if len(rows) != 240:
        raise ValueError("Missing scheduled requests")
    record = {
        "cache": cache,
        "node_inventory_reported_cached": cached,
        "ack_s": ack,
        "warnings": [e["reason"] for e in events if e["type"] == "Warning"],
        "rollout_s": ready,
        "created": pod["metadata"]["creationTimestamp"],
        "scheduled": conditions["PodScheduled"],
        "ready": conditions["Ready"],
        "started": container["state"]["running"]["startedAt"],
        "image_id": container["imageID"],
        "pull": pulls,
        "rows": rows,
    }
    print(cache, pulls, round(ready, 3), sum(r["outcome"] == "success" for r in rows), flush=True)
    if cache == "cold":
        k("scale", "deploy/gateway", "--replicas=0")
        k("wait", "--for=delete", "pod/" + pod["metadata"]["name"], "--timeout=60s")
    return record


def interrupt(k, upstream, address):
    """Remove only the disposable fixture Pod during a 30 s open-loop trace."""
    (pod,) = json.loads(k("get", "pod", "-l", "app=gateway", "-o", "json"))["items"]
    with subprocess.Popen(
        ["docker", "exec", "-i", upstream, "python", "-u", "-c", CLIENT, address],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as client:
        if client.stdout.readline().strip() != "armed":
            raise RuntimeError("Client not ready")
        started = time.monotonic()
        client.stdin.write("go\n")
        client.stdin.flush()
        time.sleep(4)
        requested = time.monotonic() - started
        k("delete", "pod/" + pod["metadata"]["name"], "--grace-period=0", "--force", "--wait=false")
        output, _ = client.communicate(timeout=50)
    k("rollout", "status", "deploy/gateway", "--timeout=60s")
    (replacement,) = json.loads(k("get", "pod", "-l", "app=gateway", "-o", "json"))["items"]
    if replacement["metadata"]["uid"] == pod["metadata"]["uid"]:
        raise ValueError("No replacement observed")
    return {"requested_s": requested, "replaced": True, "rows": json.loads(output)}


def pair(tag):
    with ExitStack() as stack:
        upstream = start(stack, tag, "upstream", "--host", "0.0.0.0", "--port", "8080")
        docker("start", upstream)
        temp = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        docker("save", "-o", str(temp / "gateway.tar"), tag)
        docker("cp", str(temp / "gateway.tar"), upstream + ":/tmp/gateway.tar")
        docker(
            "cp", str(Path(__file__).with_name("oci_fixture.py")), upstream + ":/tmp/registry.py"
        )
        docker("exec", "-d", upstream, "python", "/tmp/registry.py")
        network = "container:" + upstream
        node = start(
            stack,
            "--privileged",
            "--network",
            network,
            "--tmpfs",
            "/run",
            "--tmpfs",
            "/var/run",
            K3S,
            "server",
            "--disable=traefik,servicelb,local-storage,metrics-server",
            "--disable-default-registry-endpoint",
            "--private-registry=/registries.yaml",
        )
        registry_config = temp / "registries.yaml"
        registry_config.write_text(
            'mirrors:\n  "127.0.0.1:5000":\n    endpoint:\n      - "http://127.0.0.1:5000"\n'
        )
        docker("cp", str(registry_config), node + ":/registries.yaml")
        docker("start", node)

        def k(*args, data=None):
            return docker("exec", "-i", node, "kubectl", *args, data=data)

        for _ in range(90):
            try:
                if " Ready " in k("get", "node", "--no-headers"):
                    break
            except RuntimeError:
                pass
            time.sleep(1)
        else:
            raise RuntimeError("Disposable node did not become Ready")

        # Node Ready can precede flannel. Make at least one ordinary Pod usable
        # before measuring the image so CNI bootstrap is not counted as a pull.
        for _ in range(60):
            if k("get", "-n", "kube-system", "deploy/coredns", "--ignore-not-found", "-o", "name"):
                break
            time.sleep(1)
        k("rollout", "status", "-n", "kube-system", "deploy/coredns", "--timeout=80s")
        ref = "127.0.0.1:5000/gateway:trial"
        spec = {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "gateway"},
            "spec": {
                "replicas": 0,
                "selector": {"matchLabels": {"app": "gateway"}},
                "template": {
                    "metadata": {"labels": {"app": "gateway"}},
                    "spec": {
                        "automountServiceAccountToken": False,
                        "containers": [
                            {
                                "name": "gateway",
                                "image": ref,
                                "imagePullPolicy": "IfNotPresent",
                                "args": [
                                    "gateway",
                                    "--host",
                                    "0.0.0.0",
                                    "--port",
                                    "8080",
                                    "--upstream",
                                    "http://$(NODE_IP):8080",
                                ],
                                "env": [
                                    {
                                        "name": "NODE_IP",
                                        "valueFrom": {"fieldRef": {"fieldPath": "status.hostIP"}},
                                    }
                                ],
                                "readinessProbe": {
                                    "httpGet": {"port": 8080, "path": "/metrics"},
                                    "periodSeconds": 1,
                                },
                            }
                        ],
                    },
                },
            },
        }
        k("apply", "-f", "-", data=json.dumps(spec))
        k("expose", "deployment", "gateway", "--port=8080", "--target-port=8080")
        address = k("get", "svc", "gateway", "-o", "jsonpath={.spec.clusterIP}")
        result = [capture(k, upstream, address, cache, ref) for cache in ("cold", "warm")]
        if result[0]["image_id"] != result[1]["image_id"]:
            raise ValueError("Image changed during comparison")
        return {"startup": result, "interruption": interrupt(k, upstream, address)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image")
    parser.add_argument("output", type=Path)
    parser.add_argument("--pairs", type=int, choices=range(1, 6), default=3)
    args = parser.parse_args()
    if not re.fullmatch(r"csc4160/gateway:study-[a-f0-9]{16}", args.image):
        parser.error("Expected a locally built study image")
    args.output.mkdir(parents=True, exist_ok=False)
    for index in range(args.pairs):
        record = pair(args.image)
        (args.output / f"pair-{index}.json").write_text(json.dumps(record, indent=2) + "\n")
