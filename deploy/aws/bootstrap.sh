#!/bin/bash
# Run in a disposable Amazon Linux 2023 node. Variables are injected at launch.
set -euo pipefail
umask 077
cd /root
report() { printf '%s' "$1" > progress.txt; curl -fsS --retry 3 -T progress.txt "$STATUS" >/dev/null; }
stage=download
trap 'report "failed at $stage (line $LINENO)" || true' ERR
report "$stage"
release=https://github.com/k3s-io/k3s/releases/download/v1.34.3%2Bk3s1
curl -fsSL --retry 4 "$release/k3s" -o k3s
curl -fsSL --retry 4 "$release/sha256sum-amd64.txt" -o sums
grep -E ' +k3s$' sums | sha256sum --check -
install -m 755 k3s /usr/local/bin/k3s
export PATH=/usr/local/bin:$PATH
stage=image
report "$stage"
curl -fsS --retry 3 "$IMAGE_URL" -o study.tar.gz
echo "$DIGEST  study.tar.gz" | sha256sum --check -
modprobe overlay
modprobe br_netfilter
sysctl -w net.ipv4.ip_forward=1
printf '%s' "$TOKEN" > /root/join-token
args=(--token-file /root/join-token --node-name "study-$ROLE" --node-label "study-role=$ROLE")
if [[ "$ROLE" == control ]]; then
    args=(server --disable=traefik,servicelb,local-storage --kube-controller-manager-arg=horizontal-pod-autoscaler-sync-period=2s "${args[@]}")
else
    args=(agent --server "https://$SERVER:6443" "${args[@]}")
fi
stage=k3s
report "$stage"
systemd-run --unit=study-k3s --property=Restart=always --property=Delegate=yes --property=LimitNOFILE=1048576 /usr/local/bin/k3s "${args[@]}"
for attempt in {1..120}; do
    if k3s ctr version >/dev/null 2>&1; then break; fi
    sleep 2
done
gzip -dc study.tar.gz | k3s ctr -n k8s.io images import -
if [[ "$ROLE" != control ]]; then
    report imported
    exit 0
fi
stage=nodes
report "$stage"
k() { k3s kubectl -n queue-study "$@"; }
for attempt in {1..150}; do
    if [[ $(k get nodes --no-headers 2>/dev/null | grep -c ' Ready ' || true) == 2 ]]; then break; fi
    sleep 2
done
k get nodes -o 'custom-columns=NAME:.metadata.name,ROLE:.metadata.labels.study-role,VERSION:.status.nodeInfo.kubeletVersion' > nodes.txt
[[ $(wc -l <nodes.txt) == 3 ]]
k wait --for=condition=Ready nodes --all --timeout=80s
stage=deploy
report "$stage"
k create namespace queue-study
curl -fsS "$MANIFEST" | k apply -f -
k rollout status deployment --timeout=150s
k get pods -o 'custom-columns=APP:.metadata.labels.app,NODE:.spec.nodeName' > placement.txt
for batch in A2 A1; do
    stage=$batch
    report "$stage"
    k exec deploy/runner -- python -m src.study "$batch" --output "/tmp/$batch"
    k exec deploy/runner -- tar -C /tmp -cf - "$batch" | tar -xf -
    tar -czf "$batch.tar.gz" "$batch" nodes.txt placement.txt
    if [[ $batch == A1 ]]; then url=$A1_URL; else url=$A2_URL; fi
    curl -fsS --retry 3 -T "$batch.tar.gz" "$url"
    if [[ $batch == A2 ]]; then
        k scale deploy/gw-one-dynamic-local deploy/gw-plus-dynamic-local --replicas=0
    fi
done
report finished
