"""Build a self-contained comparison page from sanitized, verified measurements."""

import json
from pathlib import Path

from experiments.p2 import RESULTS, read, rebuild


def render(root=RESULTS, outputs=None):
    p2 = root / "p2"
    if outputs is None:
        outputs = rebuild(root)
    for path, data in outputs.items():
        if read(path) != data:
            raise ValueError(f"Run experiments.p2 --save after checking {path}")
    model = {}
    for batch in ("model", "repeat"):
        trials = read(p2 / batch / "trials.json")["runs"]
        model[batch] = {
            "summary": outputs[p2 / batch / "summary.json"],
            "runs": [
                {
                    "seed": t["seed"],
                    "mix": t["mix"],
                    "n": t["replicas"],
                    "rows": [
                        [
                            r["rid"],
                            r["kind"],
                            r["queue_s"],
                            r["first_s"],
                            r["duration_s"],
                            r["finish"],
                            r["completion_tokens"],
                            r["outcome"],
                            r["content_events"],
                            r["upstream_first_s"],
                        ]
                        for r in t["rows"]
                    ],
                }
                for t in trials
            ],
        }
    payload = {
        "model": model,
        "cloud": outputs[p2 / "comparison.json"],
        "zones": read(p2 / "cross" / "topology.json")["zones"],
    }
    encoded = json.dumps(payload, separators=(",", ":"), allow_nan=False).replace("<", r"\u003c")
    template = Path(__file__).with_suffix(".html").read_text(encoding="utf-8")
    if template.count("__P2_DATA__") != 1:
        raise ValueError("Expected one data marker in the comparison page")
    return template.replace("__P2_DATA__", encoded)


if __name__ == "__main__":
    (RESULTS / "p2" / "explorer.html").write_text(render(), encoding="utf-8")
