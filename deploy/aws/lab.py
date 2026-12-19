"""Disposable Learner Lab study. Run from the repository root."""

import argparse
import hashlib
import json
import os
import re
import secrets
import shlex
import subprocess
import sys
import tarfile
import time
from pathlib import Path

import boto3
from botocore.config import Config

if __package__:
    from .placement import ROLES, audit_placement, select_subnets
else:
    from placement import ROLES, audit_placement, select_subnets

REGION = "us-east-1"
K3S_AMD64 = "f95350e3997165974d1d1406f01aabaf869aed7ca790cc2d83a92a82f26a06c5"
PROJECT = "csc4160-study"
RATE = len(ROLES) * (0.0418 + 0.005 + 20 * 0.08 / 720)


class Lab:
    def __init__(self, folder):
        self.path = folder / "private-state.json"
        self.ec = boto3.client("ec2", region_name=REGION)
        self.s3 = boto3.client("s3", region_name=REGION, config=Config(signature_version="s3v4"))
        self.owner = boto3.client("sts", region_name=REGION).get_caller_identity()["Account"]
        self.state = json.loads(self.path.read_text()) if self.path.exists() else {}
        if self.state and self.state["owner"] != self.owner:
            raise ValueError("Wrong AWS account")

    def save(self):
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.state))
        tmp.replace(self.path)

    def plan(self, cross_az=False):
        used = [
            i
            for r in self.ec.describe_instances(
                Filters=[
                    {"Name": "instance-state-name", "Values": ["pending", "running", "stopping"]}
                ]
            )["Reservations"]
            for i in r["Instances"]
        ]
        cores = sum(i["CpuOptions"]["CoreCount"] * i["CpuOptions"]["ThreadsPerCore"] for i in used)
        subnets = self.ec.describe_subnets(
            Filters=[{"Name": "default-for-az", "Values": ["true"]}]
        )["Subnets"]
        selected = select_subnets(subnets, cross_az)
        if len(used) + len(ROLES) > 9 or cores + 2 * len(ROLES) > 32:
            raise RuntimeError("Insufficient capacity or missing default public subnet")
        ami = boto3.client("ssm", region_name=REGION).get_parameter(
            Name="/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
        )["Parameter"]["Value"]
        print(
            len(ROLES),
            "x t3.medium",
            {role: s["AvailabilityZone"] for role, s in selected.items()},
            "existing instances",
            len(used),
            "2h base estimate USD",
            round(2 * RATE, 2),
            flush=True,
        )
        return selected, ami

    def url(self, key, write=False):
        return self.s3.generate_presigned_url(
            "put_object" if write else "get_object",
            Params={"Bucket": self.state["bucket"], "Key": key},
            ExpiresIn=7200,
        )

    def up(self, image, archive, remaining, minutes, cross_az=False, k3s_binary=None):
        if self.state or remaining < 8 or minutes < 165:
            raise ValueError("Need a fresh directory, $8 available and at least 165 minutes")
        if not re.fullmatch("csc4160/gateway:study-[0-9a-f]{16}", image):
            raise ValueError("Supply the study image tag from study-up")
        selected, ami = self.plan(cross_az)
        manifest = subprocess.check_output(
            [sys.executable, "deploy/render.py"],
            env=dict(os.environ, STUDY_ENV="aws", STUDY_IMAGE=image, FOLLOWUP="0"),
        )
        with archive.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        if k3s_binary:
            with k3s_binary.open("rb") as stream:
                if hashlib.file_digest(stream, "sha256").hexdigest() != K3S_AMD64:
                    raise ValueError("Expected the official K3s v1.34.3+k3s1 amd64 binary")
        run = PROJECT + "-" + secrets.token_hex(8)
        self.state = {
            "owner": self.owner,
            "bucket": run,
            "nodes": {},
            "start": time.time(),
            "digest": digest,
            "zones": {role: s["AvailabilityZone"] for role, s in selected.items()},
            "cross_az": cross_az,
        }
        self.path.parent.mkdir(exist_ok=True, parents=True)
        self.save()
        self.s3.create_bucket(Bucket=run)
        self.state["created"] = True
        self.save()
        self.s3.put_public_access_block(
            Bucket=run,
            PublicAccessBlockConfiguration={
                k: True
                for k in [
                    "BlockPublicAcls",
                    "BlockPublicPolicy",
                    "IgnorePublicAcls",
                    "RestrictPublicBuckets",
                ]
            },
        )
        tags = [{"Key": "Project", "Value": PROJECT}, {"Key": "StudyRun", "Value": run}]
        self.s3.put_bucket_tagging(Bucket=run, Tagging={"TagSet": tags})
        self.s3.put_object(Bucket=run, Key="manifest.json", Body=manifest)
        print("Uploading study image", flush=True)
        self.s3.upload_file(str(archive), run, "gateway.tar.gz")
        if k3s_binary:
            print("Staging pinned K3s binary", flush=True)
            self.s3.upload_file(str(k3s_binary), run, "k3s")
        print("Preparing private node group", flush=True)
        sg = self.ec.create_security_group(
            GroupName=run,
            Description="Self-only K3s experiment",
            VpcId=selected["control"]["VpcId"],
            TagSpecifications=[{"ResourceType": "security-group", "Tags": tags}],
        )["GroupId"]
        self.state["group"] = sg
        self.save()
        self.ec.authorize_security_group_ingress(
            GroupId=sg,
            IpPermissions=[
                {
                    "IpProtocol": proto,
                    "FromPort": port,
                    "ToPort": port,
                    "UserIdGroupPairs": [{"GroupId": sg}],
                }
                for proto, port in [("tcp", 6443), ("udp", 8472), ("tcp", 10250)]
            ],
        )
        token = secrets.token_hex(32)
        server = ""
        bootstrap = Path(__file__).with_name("bootstrap.sh").read_text()
        root = self.ec.describe_images(ImageIds=[ami])["Images"][0]["RootDeviceName"]
        for role in ROLES:
            values = {
                "ROLE": role,
                "K3S_URL": self.url("k3s") if k3s_binary else "",
                "K3S_DIGEST": K3S_AMD64,
                "SERVER": server,
                "STATUS": self.url(role, True),
                "TOKEN": token,
                "IMAGE_URL": self.url("gateway.tar.gz"),
                "DIGEST": digest,
            }
            if role == "control":
                values.update(
                    MANIFEST=self.url("manifest.json"),
                    A1_URL=self.url("A1.tar.gz", True),
                    A2_URL=self.url("A2.tar.gz", True),
                )
            script = (
                "\n".join(k + "=" + shlex.quote(v) for k, v in values.items()) + "\n" + bootstrap
            )
            key = role + ".sh"
            self.s3.put_object(Bucket=run, Key=key, Body=script.encode())
            # No SSH key or instance profile. Only signed, per-object transfers.
            data = (
                "#!/bin/bash\nset -eu\numask 077\nshutdown -P +120\n"
                "curl -fsS --retry 4 " + shlex.quote(self.url(key)) + " -o /root/study.sh\n"
                "bash /root/study.sh > /root/study.log 2>&1\n"
            )
            node_tags = tags + [{"Key": "Name", "Value": run + "-" + role}]
            instance = self.ec.run_instances(
                ImageId=ami,
                InstanceType="t3.medium",
                MinCount=1,
                MaxCount=1,
                UserData=data,
                ClientToken=run + "-" + role,
                InstanceInitiatedShutdownBehavior="terminate",
                NetworkInterfaces=[
                    {
                        "DeviceIndex": 0,
                        "SubnetId": selected[role]["SubnetId"],
                        "AssociatePublicIpAddress": True,
                        "Groups": [sg],
                    }
                ],
                BlockDeviceMappings=[
                    {
                        "DeviceName": root,
                        "Ebs": {
                            "VolumeSize": 20,
                            "VolumeType": "gp3",
                            "DeleteOnTermination": True,
                            "Encrypted": True,
                        },
                    }
                ],
                MetadataOptions={"HttpTokens": "required", "HttpPutResponseHopLimit": 1},
                TagSpecifications=[
                    {"ResourceType": k, "Tags": node_tags} for k in ("instance", "volume")
                ],
            )["Instances"][0]
            self.state["nodes"][role] = instance["InstanceId"]
            self.save()
            if role == "control":
                server = instance["PrivateIpAddress"]
            print("Launched", role, flush=True)

    def status(self):
        bucket = self.state["bucket"]
        keys = [i["Key"] for i in self.s3.list_objects_v2(Bucket=bucket).get("Contents", [])]
        for role in ROLES:
            status = (
                self.s3.get_object(Bucket=bucket, Key=role)["Body"].read(80).decode()
                if role in keys
                else "booting"
            )
            print(role, status)
        print("Archives", [s for s in keys if s.startswith("A") and s.endswith(".tar.gz")])
        print("Elapsed minutes", round((time.time() - self.state["start"]) / 60, 1))

    def collect(self):
        available = {
            e["Key"]
            for e in self.s3.list_objects_v2(Bucket=self.state["bucket"]).get("Contents", [])
        }
        if not {"A1.tar.gz", "A2.tar.gz"} <= available:
            raise RuntimeError("Both archives must finish before collection")
        for batch in ("A1", "A2"):
            dest = self.path.parent / batch
            archive = dest.with_suffix(".tar.gz")
            self.s3.download_file(self.state["bucket"], archive.name, str(archive))
            with tarfile.open(archive) as stream:
                for member in stream:
                    if not member.isfile():
                        continue
                    if member.name not in ("nodes.txt", "placement.txt") and not re.fullmatch(
                        batch + r"/[a-z0-9.-]+", member.name
                    ):
                        raise ValueError("Unexpected entry in study export")
                    if member.size > 16 * 1024 * 1024:
                        raise ValueError("Oversized or non-regular entry")
                    path = self.path.parent / member.name
                    if path.exists():
                        if path.read_bytes() != stream.extractfile(member).read():
                            raise FileExistsError(path)
                    else:
                        stream.extract(member, self.path.parent, filter="data")
            for name, expected in json.loads((dest / "checksums.json").read_text()).items():
                if Path(name).name != name:
                    raise ValueError("Invalid measurement checksum")
                with (dest / name).open("rb") as stream:
                    if hashlib.file_digest(stream, "sha256").hexdigest() != expected:
                        raise ValueError("Invalid measurement checksum")
            print("Verified", batch, len(list(dest.glob("*.gz"))), "trials")
        discovered = self.ec.describe_instances(InstanceIds=list(self.state["nodes"].values()))
        instances = {i["InstanceId"]: i for r in discovered["Reservations"] for i in r["Instances"]}
        audit = audit_placement(
            self.state, instances, (self.path.parent / "placement.txt").read_text()
        )
        (self.path.parent / "topology.json").write_text(json.dumps(audit, indent=2) + "\n")
        print("Verified zones", audit["zones"])

    def down(self):
        run = self.state["bucket"]
        if not re.fullmatch(PROJECT + "-[a-f0-9]{16}", run):
            raise ValueError("Invalid run identifier")
        filters = [
            {"Name": "tag:Project", "Values": [PROJECT]},
            {"Name": "tag:StudyRun", "Values": [run]},
        ]

        def active():
            return [
                i["InstanceId"]
                for r in self.ec.describe_instances(Filters=filters)["Reservations"]
                for i in r["Instances"]
                if i["State"]["Name"] != "terminated"
            ]

        ids = active()
        if ids:
            if not set(ids).issubset(self.state["nodes"].values()):
                raise RuntimeError("Unexpected instance, check launch records")
            self.ec.terminate_instances(InstanceIds=ids)
            self.ec.get_waiter("instance_terminated").wait(InstanceIds=ids)
        groups = self.ec.describe_security_groups(Filters=filters)["SecurityGroups"]
        for group in groups:
            if group["GroupId"] != self.state.get("group") or group["GroupName"] != run:
                raise RuntimeError("Unexpected security group")
            self.ec.delete_security_group(GroupId=group["GroupId"])
        if self.state.get("created"):
            ownership = {"Bucket": run, "ExpectedBucketOwner": self.owner}
            entries = self.s3.list_objects_v2(**ownership)
            allowed = (
                set(ROLES)
                | {r + ".sh" for r in ROLES}
                | {"manifest.json", "gateway.tar.gz", "k3s", "A1.tar.gz", "A2.tar.gz"}
            )
            keys = {i["Key"] for i in entries.get("Contents", [])}
            if entries["IsTruncated"] or keys - allowed:
                raise RuntimeError("Unexpected bucket contents")
            if keys:
                self.s3.delete_objects(**ownership, Delete={"Objects": [{"Key": k} for k in keys]})
            self.s3.delete_bucket(**ownership)
            self.state["created"] = False
            self.save()
        if (
            active()
            or self.ec.describe_volumes(Filters=filters)["Volumes"]
            or self.ec.describe_security_groups(Filters=filters)["SecurityGroups"]
        ):
            raise RuntimeError("Verify remaining study resources")
        print("No residual study instances, volumes or security groups. Study bucket removed.")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=["plan", "up", "status", "collect", "down"])
    p.add_argument("--state", type=Path, required=True)
    p.add_argument("--image")
    p.add_argument("--archive", type=Path)
    p.add_argument("--remaining", type=float, default=0)
    p.add_argument("--minutes", type=int, default=0)
    p.add_argument("--cross-az", action="store_true", help="Require two distinct AZs in one VPC")
    p.add_argument("--k3s-binary", type=Path, help="Stage a verified K3s Linux amd64 release")
    args = p.parse_args()
    lab = Lab(args.state)
    if args.action == "up":
        lab.up(
            args.image, args.archive, args.remaining, args.minutes, args.cross_az, args.k3s_binary
        )
    elif args.action == "plan":
        lab.plan(args.cross_az)
    else:
        getattr(lab, args.action)()
