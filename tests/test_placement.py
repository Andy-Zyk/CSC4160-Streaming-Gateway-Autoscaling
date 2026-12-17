import pytest

from deploy.aws.placement import audit_placement, select_subnets


def subnet(name, vpc="one", count=10, public=True):
    return {
        "SubnetId": "test-" + name + vpc,
        "AvailabilityZone": name,
        "VpcId": vpc,
        "AvailableIpAddressCount": count,
        "MapPublicIpOnLaunch": public,
    }


def test_same_zone_still_default():
    result = select_subnets([subnet("b"), subnet("a")])
    assert result["control"] == result["gateway"] == subnet("a")


def test_cross_az_requires_two_eligible_zones_in_the_same_vpc():
    result = select_subnets(
        [subnet("b", "other"), subnet("a"), subnet("c", count=1), subnet("d")], True
    )
    assert result == {"control": subnet("a"), "gateway": subnet("d")}


@pytest.mark.parametrize(
    "subnets",
    [
        [],
        [subnet("a")],
        [subnet("a"), subnet("b", "two")],
        [subnet("a"), subnet("b", public=False)],
    ],
)
def test_preflight_does_not_silently_fall_back(subnets):
    with pytest.raises(ValueError):
        select_subnets(subnets, True)


def placement():
    state = {
        "nodes": {"control": "n1", "gateway": "n2"},
        "zones": {"control": "a", "gateway": "b"},
        "bucket": "s",
        "digest": "hash",
        "cross_az": True,
    }
    instances = {
        k: {
            "State": {"Name": "running"},
            "Placement": {"AvailabilityZone": v},
            "Tags": [{"Key": "StudyRun", "Value": "s"}],
        }
        for k, v in [("n1", "a"), ("n2", "b")]
    }
    pods = "APP NODE\nrunner study-control\nup-one study-control\ngw-one study-gateway\n"
    return state, instances, pods


def test_audited_placement_excludes_instance_ids():
    report = audit_placement(*placement())
    assert report["zones"] == {"control": "a", "gateway": "b"}
    assert "n1" not in str(report) and "n2" not in str(report)


def test_collect_legacy_same_zone_state():
    state, instances, pods = placement()
    state["zone"] = "a"
    del state["zones"], state["cross_az"]
    with pytest.raises(ValueError, match="Actual zones"):
        audit_placement(state, instances, pods)
    instances["n2"]["Placement"]["AvailabilityZone"] = "a"
    report = audit_placement(state, instances, pods)
    assert report["zones"] == {"control": "a", "gateway": "a"}
    assert report["cross_az"] is False


@pytest.mark.parametrize("fault", ["node", "tag", "zone", "topology", "pod", "missing"])
def test_incompatible_evidence_rejected(fault):
    state, instances, pods = placement()
    if fault == "node":
        instances["n2"]["State"]["Name"] = "stopped"
    elif fault == "tag":
        instances["n2"]["Tags"] = []
    elif fault == "zone":
        instances["n2"]["Placement"]["AvailabilityZone"] = "a"
    elif fault == "topology":
        state["cross_az"] = False
    elif fault == "pod":
        pods = pods.replace("study-gateway", "study-control")
    else:
        pods = pods.split("gw-one")[0]
    with pytest.raises(ValueError):
        audit_placement(state, instances, pods)
