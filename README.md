# Bottleneck-aware autoscaling for streaming AI gateways

When a streaming request waits several seconds for its first reply, would one more gateway replica help? This project measures the effect on a real Kubernetes Deployment. A controlled upstream emits five ordered server-sent events (SSE) and an end event. Each gateway has four active stream slots. The client records first content, completion and inter-chunk stalls.

![Five-run results and paired scale-out effects](results/overview.png)

## Results

Across 175 main trials, the same scale-out action had very different effects. In a healthy burst, the second replica delivered **329.6 additional timely completions** on average (292–345). With limited upstream capacity, it added **3.2** (3–4). Each comparison used the same arrival schedule in both lanes.

| Scenario | CPU HPA timely | Concurrency timely | Guarded timely | Scheduled replica-seconds, concurrency → guarded |
| --- | ---: | ---: | ---: | ---: |
| Burst | 7.50% | 89.75% | 89.25% | 68.7 → 67.7 |
| Limited | 5.97% | 7.10% | 7.19% | 94.9 → 36.0 |
| Recovery | 5.70% | 78.35% | 64.41% | 149.8 → 107.2 |
| Slow output | 2.08% | 85.62% | 63.77% | 75.4 → 69.6 |
| Cancellation | 6.09% | 45.31% | 26.25% | 27.5 → 22.3 |

The guard reduced scheduled replica-seconds by 62% under sustained upstream limits. All requests completed in that scenario, but the mean of per-run first-content p95 values rose from 4.78 s to 6.30 s. During recovery, holding capacity too long increased queue overflow to 1.47%. A single-step probe also reacted slowly to long streams. These results motivated the independent follow-up.

In 60 follow-up trials, the adaptive variant raised the timely fraction from **59.31% to 84.77%** for slow output and from **64.94% to 71.74%** during recovery. Concurrency alone reached 85.62% and 78.45% respectively. The adaptive variant used 112.2 scheduled replica-seconds during recovery versus 151.2 for concurrency alone. When arrivals surged while the upstream stayed limited, the adaptive variant also scaled out. Its p95 climbed to 12.40 s versus 7.37 s for the original guard. A sudden rise in backlog is an ambiguous recovery signal.

Together the two suites recorded **93,320 offered requests** across 235 trials. There were 85,996 complete streams, 5,829 rejections at the shared queue budget and 1,495 intentional disconnects. Node and HPA sampling covered part of the run, with a short gap during a collector restart. Per-trial summaries use the independent client and Pod records.

A separate scale-in check confirmed that all 40 accepted requests delivered complete streams, including the 20 on the retiring Pod. In a live Kubernetes Service check all 384 requests finished while the controller scaled from one to four replicas and returned to one after traffic subsided.

## Run the system locally

Use Docker with Linux containers, Bash, Python 3.13 and [uv](https://docs.astral.sh/uv/). The measured node used the official K3s binary and offline images packaged locally. The launcher uses the matching upstream K3s image. The reference host provided Docker with 10 logical CPUs and about 8 GiB of RAM. The launcher creates a privileged K3s container named `csc4160-lab` and a dedicated Docker volume. It invokes the node's own kubectl. All three published ports bind to localhost. The lab uses synthetic data and needs no model credentials or GPU.

```bash
uv sync --locked
uv run --locked pytest -q
./lab.sh up
./lab.sh status
curl -N 'http://127.0.0.1:14162/stream?rid=example'
```

Open [Grafana](http://127.0.0.1:14160/d/streaming/streaming-gateway-experiments) for the provisioned viewer dashboard or [Prometheus](http://127.0.0.1:14161) for raw series. The live controller watches the guarded Deployment between runs. The public stream endpoint uses a Kubernetes Service. The benchmark routes directly to Ready Pods using least outstanding requests so that new connections can use new capacity immediately.

### Live demonstration

```bash
./lab.sh demo
./lab.sh drain
```

1. During the first 15 seconds of measured traffic, the shared upstream in each lane can serve four streams at once. Watch upstream first-content time and the guarded lane's hold/probe decisions.
2. The upstream recovers as arrivals rise from 12 to 33 requests/s for 17 seconds. Compare requested and Ready replicas, local queues and timely completions. The CPU lane uses Kubernetes HPA.
3. Arrivals fall to 4/s for 12 seconds. Watch the stabilization period and scale-in. The separate drain check starts 20 requests on each of two Pods, scales to one, and checks delivery on the terminating Pod.

The benchmark driver owns replica decisions during a run. The launcher pauses the idle controller for that interval and restores it on exit. Run one command at a time in each namespace. The demo writes a timestamped raw directory. Use `./lab.sh stop` to stop the dedicated node. A subsequent `./lab.sh up` refreshes deployments and initializes a new dashboard session.

## Reproduce the experiments

Recompute the committed summaries and figure offline with the following commands. The analyzer checks trial IDs and reconstructs each arrival trace from the saved seed before calculating statistics.

```bash
uv run --locked python -m experiments.evaluate
FOLLOWUP=1 uv run --locked python -m experiments.evaluate
uv run --locked python -m experiments.plot
```

For new measurements use `./lab.sh run` for the original seven lanes, then `./lab.sh replicate` for the three-lane follow-up. Each command prints its output directory. For example, use the printed directory as `--input` and a new file as `--output` when running the analyzer. A short demonstration can use `./lab.sh run --seeds 5555 --scenarios burst`. The full analyzer expects all scenarios and policies for every selected seed. To sample HPA and node utilization in another terminal, run `uv run python experiments/observe.py --container csc4160-lab --output /tmp/node-samples.jsonl` and interrupt it after the run.

For a lightweight HTTP check outside Kubernetes, use `uv run python -m experiments.benchmark --smoke`. It launches separate local processes and reserves a fresh `results/smoke` directory.

## Experimental design

| Lane | Replica policy |
| --- | --- |
| one / four | Constant one or four Pods |
| cpu | Kubernetes HPA, target 60% of a 100m CPU request, 1–4 replicas |
| concurrency | Total in-flight and queued requests divided by three, rounded up and clamped to 1–4 |
| guard | Same target with a 160 ms upstream first-content threshold, explicit throttling feedback and a bounded hold |
| sensitive | Same guard with a 320 ms threshold |
| plus | Start with one replica and request a second on the first control tick at or after four seconds |
| adaptive | Follow-up policy with quicker checks during holds, a 24 s maximum hold and direct scale-out for slow output |

Gateway Pods report the median local wait, upstream first-content delay and maximum chunk gap of recently completed requests over four seconds. The controller takes the median of populated Pod signals. A slow upstream or a recent HTTP 429 pauses scale-out for up to 12 s before probing one replica. A gap of at least 120 ms prompts a one-replica step. Local CPU pressure (0.35 cores per Pod) or a high process RSS watermark (100 MiB) overrides the guard. Scale-in uses eight seconds of stabilization. Terminating gateways have a two-second pre-stop interval and a 30-second Kubernetes termination grace period.

The measurement driver and controller share a runner Pod. The policy receives gateway observations only. Workload profile names, future arrivals and simulator queues are excluded from the decision inputs. The runner samples roughly twice per second and makes ordinary decisions about every two seconds. K3s uses a two-second HPA sync interval and Metrics Server samples every 15 s. The HPA receives CPU measurements on a different cadence from the custom controller.

| Scenario | Arrival schedule and upstream settings |
| --- | --- |
| Burst | Healthy upstream, 7/s for 3 s then 32/s for 18 s |
| Limited | Four upstream slots, 240 ms to first content, 50 ms gaps, 11/s for 21 s |
| Recovery | Limited at 12/s for 15 s, healthy at 33/s for 17 s, then healthy at 4/s for 12 s |
| Slow output | 40 ms to first content, 180 ms gaps, 13/s for 20 s |
| Cancellation | Slow output at 16/s for 8 s, every third request disconnects after its first chunk |
| Still limited | Follow-up stress case, limited at 11/s for 8 s then 25/s for 7 s |

Healthy service uses 64 upstream slots, a 40 ms initial delay and four 40 ms gaps. The runner caps admitted work at 64 waiting slots plus four active slots per Ready replica. Overflow is recorded as `queue_full`. Each lane has its own upstream and Deployment. Lanes start together on one node with seeded open-loop traffic. Scenario order and task launch order vary by seed. The main experiment uses 4161–4165. The follow-up uses 4211–4215 and repeats limited, recovery and slow output alongside still-limited traffic.

## Reading the evidence

- **Timely** requires all five chunks in order, an end event and first content within 500 ms. The denominator includes all offered requests. Intentional cancellations are listed separately from errors. Throughput includes time spent draining after arrivals stop. Latency percentiles include successful streams only.
- **Replica-seconds** integrate observed Pod counts until each trial finishes. Scheduled counts include terminating Pods until they leave the active inventory. Ready and desired counts are also stored. All lanes share one node, so these measurements quantify allocation, with no inference about bill savings.
- **Paired +1 effect** counts additional timely completions among identical arrivals scheduled from the actual scale request onward, compared with the fixed-one lane. It includes startup delay. The two runs have separate physical queues and scheduling jitter.
- **Follow-up** tests a change motivated by the first experiment. During a hold the adaptive policy checks approximately twice per second. A backlog increase of at least ten requests per second releases the hold unless the upstream reports throttling. The still-limited case tests the cost of a false recovery decision.
- **Scope** covers gateway behavior with synthetic streams on a single local K3s node. The trials share host resources. Synthetic timing and explicit connection limits do not establish production model or GPU performance. Five-run ranges describe observed variation.

Raw request records and control samples are in [formal](results/formal/) and [replication](results/replication/). See [main summary](results/formal.json), [follow-up summary](results/replication.json), [scale-in check](results/drain.json), [sampled node and HPA readings](results/node.jsonl) and [environment and provenance](results/metadata.json).
