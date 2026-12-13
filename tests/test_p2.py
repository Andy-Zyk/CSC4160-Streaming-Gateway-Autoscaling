import pytest

from experiments.p2 import RESULTS, matched, read, validate_topology
from src.chat_stream import ChatStream


def test_match_by_seed_not_aggregate():
    before = [{"seed": 1, "p95": 1.5}, {"seed": 2, "p95": 3.5}]
    after = [{"seed": 1, "p95": 1.0}, {"seed": 2, "p95": 5.5}]
    result = matched(before, after, ["p95"])["p95"]
    assert result["delta"]["values"] == [-0.5, 2.0]
    assert result["delta"]["mean"] == 0.75
    with pytest.raises(ValueError):
        matched(before, after[::-1], ["p95"])
    with pytest.raises(ValueError):
        matched(before * 2, after * 2, ["p95"])
    after[1]["p95"] = None
    assert matched(before, after, ["p95"])["p95"] is None


@pytest.mark.parametrize("fault", ["same-zone", "provider", "missing-runner", "wrong-image"])
def test_cannot_substitute_old_results(fault):
    topology = read(RESULTS / "p2/cross/topology.json")
    reference = read(RESULTS / "paired/provenance.json")
    validate_topology(topology, reference)
    if fault == "same-zone":
        topology["zones"]["gateway"] = topology["zones"]["control"]
    elif fault == "provider":
        topology["placement"]["up-one-dynamic-local"] = "study-gateway"
    elif fault == "missing-runner":
        del topology["placement"]["runner"]
    else:
        topology["archive_sha256"] = "wrong"
    with pytest.raises(ValueError):
        validate_topology(topology, reference)


@pytest.mark.parametrize("batch,trials,requests", [("A1", 40, 21040), ("A2", 20, 8280)])
def test_cross_zone_raw_accounting(batch, trials, requests):
    folder = RESULTS / "p2/cross" / batch
    actual = read(folder / "summary.json")
    assert len(list(folder.glob("*.json.gz"))) == actual["trials"] == trials
    assert sum(actual["outcomes"].values()) == requests
    assert actual["environment"] == "aws"


def test_explorer_exports_only_numeric_and_categorical_fields():
    page = (RESULTS / "p2/explorer.html").read_text(encoding="utf-8")
    assert "__P2_DATA__" not in page
    assert '"zones":{"control":"us-east-1a","gateway":"us-east-1b"}' in page
    assert '"seed":5201' in page and '"seed":5303' in page
    assert "aws_secret_access_key" not in page
    assert "Only give the integer" not in page
    assert "fetch(" not in page


def test_incomplete_event_after_terminator_is_not_success():
    stream = ChatStream()
    stream.feed(b'data: {"choices":[{"index":0,"delta":{"content":"a"},"finish_reason":"stop"}]}\n')
    stream.feed(b"\n")
    stream.feed(b"data: [DONE]\n")
    stream.feed(b"\n")
    assert stream.summary()["outcome"] == "success"
    stream.feed(b"data: {")
    assert stream.summary()["outcome"] == "incomplete"


def test_limit_is_per_event():
    stream = ChatStream()
    with pytest.raises(ValueError):
        for _ in range(20):
            stream.feed(b"data: " + b"x" * 60000)
