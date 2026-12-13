"""Read-only localhost registry fixture for a single docker-save OCI archive."""

import hashlib
import json
import tarfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def routes(path):
    data = {"/v2/": (b"{}", "application/json")}
    with tarfile.open(path) as archive:

        def get(ref):
            key = ref["digest"]
            body = archive.extractfile("blobs/" + key.replace(":", "/")).read()
            if "sha256:" + hashlib.sha256(body).hexdigest() != key:
                raise ValueError("Invalid blob digest")
            return body, ref["mediaType"]

        (ref,) = json.load(archive.extractfile("index.json"))["manifests"]
        while "index" in ref["mediaType"] or "manifest.list" in ref["mediaType"]:
            (ref,) = [
                m
                for m in json.loads(get(ref)[0])["manifests"]
                if m.get("platform", {}).get("architecture") == "amd64"
                and m["platform"]["os"] == "linux"
            ]
        doc = get(ref)
        data["/v2/gateway/manifests/trial"] = doc
        data["/v2/gateway/manifests/" + ref["digest"]] = doc
        manifest = json.loads(doc[0])
        for blob in [manifest["config"], *manifest["layers"]]:
            data["/v2/gateway/blobs/" + blob["digest"]] = get(blob)
    return data


class Handler(BaseHTTPRequestHandler):
    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        key = self.path.split("?")[0]
        if key not in self.server.routes:
            self.send_error(404)
            return
        body, mime = self.server.routes[key]
        self.send_response(200)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Docker-Content-Digest", "sha256:" + hashlib.sha256(body).hexdigest())
        self.end_headers()
        if self.command == "GET":
            self.wfile.write(body)


if __name__ == "__main__":
    server = ThreadingHTTPServer(("127.0.0.1", 5000), Handler)
    server.routes = routes("/tmp/gateway.tar")
    server.serve_forever()
