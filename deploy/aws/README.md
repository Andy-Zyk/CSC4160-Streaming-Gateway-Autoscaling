# EC2 validation runbook

Local analysis needs no AWS account. The commands below are optional, **billable**, and intended for a disposable AWS Academy lab in us-east-1. Use your own short-lived AWS profile. Confirm the account, permitted instance types, current budget and remaining session time first. Starting a lab can restart unrelated instances. Do not alter them as part of this runbook.

## Deployment

The validated topology uses two on-demand Linux t3.medium instances in one default subnet. One hosts K3s server, the runner and upstream simulators. The other hosts all gateways. Cross-node traffic uses private addresses. It is a gateway/upstream isolation test, not a multi-worker gateway test.

The first four-node attempt lost two nodes to Lab automation. No measurements from it are included. Both attempts were cleaned up. The two-node design was verified using the node and Pod placement records in [provenance](../../results/paired/provenance.json).

- The two instances require four vCPUs in total, one 20 GB gp3 root volume each and outbound HTTPS access. The security group permits only group peers on the necessary K3s ports. There is no SSH rule, instance profile or public management endpoint.
- One private S3 bucket stages the image, manifests and short-lived bootstrap files. Per-object signed URLs expire in two hours. The bootstrap contains temporary join material, so neither bucket contents nor EC2 user data should be published. The AMI is resolved with the public Amazon Linux 2023 SSM parameter.
- The launcher requests instance termination on guest shutdown and schedules shutdown after 120 minutes during boot. This fallback depends on successful boot and does not remove S3 or networking. Always run explicit cleanup.
- At the study's reference rates, two nodes for two hours cost roughly USD 0.20 before extra CPU credits, transfer and S3. Recheck [EC2](https://aws.amazon.com/ec2/instance-types/t3/), [gp3](https://aws.amazon.com/ebs/pricing/) and [public IPv4](https://aws.amazon.com/vpc/pricing/) prices. Fees can lag. Stop starting batches at a projected USD 6 and reserve the last USD 2 of the project budget for collection and cleanup. Node time is not application Pod time.

## Optional cross-zone repeat

The default uses the same subnet for both nodes. Add `--cross-az` to **both** plan and up to require two subnets in distinct Availability Zones within one VPC. The command fails if they are unavailable. Inter-zone transfer may incur additional charges. The P2 comparison expects the same control zone and image archive as the P0 measurement. A fresh rebuild of the latest source is a different experiment. Preserve the original compressed archive outside Git for exact replication.

The pinned Linux binary can be staged in the temporary private bucket with `--k3s-binary /path/to/k3s`. The launch tool checks its SHA-256 against the [K3s v1.34.3+k3s1 release](https://github.com/k3s-io/k3s/releases/tag/v1.34.3%2Bk3s1). Without that option nodes fetch the same pinned binary directly. Staging removes a dependency on external GitHub connectivity during node initialization.

Run `aws-collect` **before** terminating instances. It verifies actual instance states, run tags, zones and workload placement, then exports a sanitized `topology.json`. Keep the state file and signed bootstrap scripts private. Only the topology, selected batch manifests, checksums and compressed measurements are suitable for the experiment archive. If a launch fails, clean up its unique state directory before retrying with a different one.

## Commands

Run from repository root with Bash, Docker and uv. Keep the state directory private, outside the repository and outside synced coursework folders. The AWS SDK uses the normal profile chain. An isolated credentials file also works with AWS_SHARED_CREDENTIALS_FILE and AWS_PROFILE. No credential values belong in command arguments.

1. Check the intended identity using your AWS tools. Run `./lab.sh aws-plan --state "$state"` for a read-only capacity and subnet check. Set `state` to a new private absolute directory first. The preflight cannot guarantee permission to launch instances.
2. Build the study image locally. For a running local lab, use `./lab.sh study-up`. Then export exactly the image tag shown by the runner.
3. Substitute **current** available dollars and remaining minutes. The launcher requires at least USD 8 and 165 minutes. Do not launch if the lab prohibits the resources or session duration.
4. Check progress until the control status reads `finished`. Collect and verify both archives. If a stage fails, investigate the status and clean up the run before retrying.
5. Run the cleanup command even if deployment or collection failed. It checks the original account and filters by project and run tags. Confirm zero matching instances, volumes, security groups and buckets in AWS. Do not reset the lab.

```bash
set -euo pipefail
export MSYS_NO_PATHCONV=1
state="$HOME/.aws/csc4160-$(date +%Y%m%d-%H%M%S)"
if command -v cygpath >/dev/null; then state=$(cygpath -m "$state"); fi
mkdir -m 700 "$state"
./lab.sh aws-plan --state "$state"
image=$(docker exec csc4160-lab kubectl -n queue-study get deploy runner -o jsonpath='{.spec.template.spec.containers[0].image}')
docker save "$image" | gzip -1 > "$state/gateway.tar.gz"
# Supply actual values based on the Lab display before this step.
./lab.sh aws-up --state "$state" --image "$image" --archive "$state/gateway.tar.gz" \
  --remaining "${AVAILABLE_USD:?}" --minutes "${REMAINING_MINUTES:?}"
./lab.sh aws-status --state "$state"
```

After completion, in the same shell:

```bash
./lab.sh aws-collect --state "$state"
uv run --locked python -m experiments.fairness "$state/A1"
uv run --locked python -m experiments.fairness "$state/A2"
./lab.sh aws-down --state "$state"
```

On Git Bash, use a native Windows path in the Python arguments if MSYS path conversion is disabled. The printed time estimate excludes retries and the creation of infrastructure. Keep an independent cleanup reminder within the active lab session. If access expires, refresh the same lab profile and resume with the same state directory.
