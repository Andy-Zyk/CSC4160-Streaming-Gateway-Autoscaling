#!/usr/bin/env bash
# Run from the project root. All kubectl calls target the dedicated Docker node.
set -euo pipefail
# Git Bash must leave Linux paths in docker exec arguments unchanged.
export MSYS_NO_PATHCONV=1
node=csc4160-lab
ns=streaming
k() { docker exec -i "$node" kubectl -n "$ns" "$@"; }

wait_for_cluster() {
    for attempt in {1..90}; do
        if k get nodes --no-headers 2>/dev/null | grep -q ' Ready '; then
            return
        fi
        sleep 1
    done
    echo "K3s did not become Ready" >&2
    exit 1
}

live() {
    k exec deploy/runner -- python -c "import urllib.request; urllib.request.urlopen('http://up-guard:8080/profile/healthy', data=b'').read()"
    k apply -f - < deploy/live.yaml
    k rollout status deploy/controller --timeout=90s
    k patch svc runner -p '{"spec":{"selector":{"app":"controller"}}}'
}

pause_live() {
    if k get deploy controller --ignore-not-found -o name | grep -q controller; then
        k scale deploy/controller --replicas=0
        k rollout status deploy/controller --timeout=90s
        while [[ -n "$(k get pod -l app=controller -o name)" ]]; do sleep 1; done
    fi
    k patch svc runner -p '{"spec":{"selector":{"app":"runner"}}}'
}

case "${1:-}" in
    aws-plan|aws-up|aws-status|aws-collect|aws-down)
        action=${1#aws-}
        shift
        uv run --no-project --with boto3 --with aiohttp --python 3.13 python deploy/aws/lab.py "$action" "$@"
        ;;
    console)
        uv run --locked python -m experiments.console
        ;;
    study-up|p1-up)
        ns=queue-study
        wait_for_cluster
        tag=$(sha256sum Dockerfile requirements.txt src/*.py | sha256sum | cut -c1-16)
        export STUDY_IMAGE="csc4160/gateway:study-$tag" STUDY_ENV=local-k3s
        if [[ $1 == p1-up ]]; then
            ns=p1-study
            export STUDY_ENV=p1
        fi
        docker build -t "$STUDY_IMAGE" .
        docker save "$STUDY_IMAGE" | docker exec -i "$node" ctr -n k8s.io images import -
        k create namespace "$ns" --dry-run=client -o yaml | k apply -f -
        uv run --locked python deploy/render.py | k apply -f -
        k rollout status deployment --timeout=180s
        ;;
    p1-restart)
        ns=p1-study
        k exec deploy/runner -- python -m src.resilience
        ;;
    p1)
        ns=p1-study
        batch=${2:?Provide a batch}
        case "$batch" in pilot|surface|tune|probe|focus) ;; *) exit 2 ;; esac
        name="p1-$batch-$(date +%Y%m%d-%H%M%S)-$$"
        dest="results/studies/$name"
        mkdir -p results/studies
        mkdir "$dest"
        echo "Run $dest"
        k exec deploy/runner -- python -m src.p1 "$batch" "/tmp/$name"
        k exec deploy/runner -- tar -C "/tmp/$name" -cf - . | tar -xf - -C "$dest"
        echo "Saved $dest"
        ;;
    study)
        ns=queue-study
        shift
        batch=${1:?Provide a study batch}
        case "$batch" in D|L1|L2|recovery|limited|burst) ;; *) exit 2 ;; esac
        name="$batch-$(date +%Y%m%d-%H%M%S)-$$"
        dest="results/studies/$name"
        mkdir -p results/studies
        mkdir "$dest"
        echo "Run $dest"
        k exec deploy/runner -- python -m src.study "$@" --output "/tmp/$name"
        k exec deploy/runner -- tar -C "/tmp/$name" -cf - . | tar -xf - -C "$dest"
        echo "Saved $dest"
        ;;
    up)
        if ! docker container inspect "$node" >/dev/null 2>&1; then
            docker run -d --name "$node" --privileged --tmpfs /run --tmpfs /var/run \
                -v csc4160-kube-data:/var/lib/rancher/k3s \
                -p 127.0.0.1:14160:30000 -p 127.0.0.1:14161:30001 -p 127.0.0.1:14162:30002 \
                rancher/k3s:v1.34.3-k3s1 server --disable=traefik,servicelb,local-storage \
                --kube-controller-manager-arg=horizontal-pod-autoscaler-sync-period=2s
        else
            docker start "$node"
        fi
        wait_for_cluster
        docker build -t csc4160/gateway:lab -t csc4160/gateway:followup -t csc4160/gateway:live .
        for image in prom/prometheus:v3.5.0 grafana/grafana:12.3.1; do
            docker image inspect "$image" >/dev/null 2>&1 || docker pull "$image"
        done
        docker save csc4160/gateway:lab csc4160/gateway:followup csc4160/gateway:live \
            prom/prometheus:v3.5.0 grafana/grafana:12.3.1 | docker exec -i "$node" ctr -n k8s.io images import -
        for ns in followup streaming; do
            k create namespace "$ns" --dry-run=client -o yaml | k apply -f -
            if [[ "$ns" == followup ]]; then
                FOLLOWUP=1 uv run --locked python deploy/render.py | k apply -f -
            else
                uv run --locked python deploy/render.py | k apply -f -
                uv run --locked python deploy/monitoring.py | k apply -f -
            fi
            k rollout restart deployment
            k wait --for=condition=Available deployment --all --timeout=180s
            k rollout status deploy/runner --timeout=120s
        done
        k rollout status deploy/up-guard --timeout=120s
        live
        ;;
    live)
        live
        ;;
    run|demo|replicate)
        task=$1
        shift
        if [[ "$task" == replicate ]]; then
            ns=followup
            set -- --seeds 4211 4212 4213 4214 4215 "$@"
        else
            pause_live
            trap live EXIT
            if [[ "$task" == demo ]]; then
                set -- --scenarios mixed --seeds 6000 --lanes guard concurrency cpu "$@"
            fi
        fi
        name="$task-$(date +%Y%m%d-%H%M%S)"
        dest="results/$name"
        mkdir -p "$dest"
        k exec deploy/runner -- python -m src.lab --output "/tmp/$name" "$@"
        k exec deploy/runner -- tar -C "/tmp/$name" -cf - . | tar -xf - -C "$dest"
        echo "Saved $dest"
        ;;
    drain)
        k exec -i deploy/runner -- python - < experiments/drain.py
        ;;
    status)
        k get deployments,hpa
        ;;
    stop)
        docker stop "$node"
        ;;
    *)
        echo 'Usage: ./lab.sh up | status | live | demo | run | replicate | drain | study-up | study BATCH | p1-up | p1 BATCH | p1-restart | console | aws-{plan,up,status,collect,down} | stop' >&2
        exit 2
        ;;
esac
