"""Select and audit a two-node topology without importing the AWS SDK."""

ROLES = ("control", "gateway")


def select_subnets(subnets, cross_az=False):
    eligible = sorted(
        (s for s in subnets if s["MapPublicIpOnLaunch"] and s["AvailableIpAddressCount"] >= 4),
        key=lambda s: (s["AvailabilityZone"], s["SubnetId"]),
    )
    for first in eligible:
        if not cross_az:
            return dict.fromkeys(ROLES, first)
        for other in eligible:
            if (
                first["VpcId"] == other["VpcId"]
                and first["AvailabilityZone"] != other["AvailabilityZone"]
            ):
                return {"control": first, "gateway": other}
    raise ValueError("No suitable subnets for this topology in one VPC")


def audit_placement(state, instances, placements):
    """Cross-check actual EC2 zone assignments and Kubernetes pod placement."""
    if set(state["nodes"]) != set(ROLES):
        raise ValueError("Both study nodes are required")
    zones = {}
    for role, instance_id in state["nodes"].items():
        node = instances[instance_id]
        tags = {v["Key"]: v["Value"] for v in node.get("Tags", [])}
        if tags.get("StudyRun") != state["bucket"] or node["State"]["Name"] != "running":
            raise ValueError("Unexpected instance identity or state")
        zones[role] = node["Placement"]["AvailabilityZone"]
    if "zones" in state:
        requested_zones, cross_az = state["zones"], state["cross_az"]
    else:
        # The original launcher recorded the shared subnet's zone once.
        requested_zones, cross_az = dict.fromkeys(ROLES, state["zone"]), False
    if zones != requested_zones or (len(set(zones.values())) == 2) != cross_az:
        raise ValueError("Actual zones do not match the requested topology")
    apps = {}
    for line in placements.splitlines()[1:]:
        app, node = line.split()
        expected = "study-gateway" if app.startswith("gw-") else "study-control"
        if node != expected:
            raise ValueError("Incorrect pod placement")
        apps[app] = node
    if "runner" not in apps or not any(a.startswith("gw-") for a in apps):
        raise ValueError("Missing study deployments")
    if any("up-" + a[3:] not in apps for a in apps if a.startswith("gw-")):
        raise ValueError("Missing matching upstream deployment")
    return {
        "zones": zones,
        "cross_az": cross_az,
        "placement": apps,
        "archive_sha256": state["digest"],
    }
