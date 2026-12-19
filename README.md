# Bottleneck-aware autoscaling for streaming AI gateways

[![Reproduce gateway evidence](https://github.com/Andy-Zyk/CSC4160-Streaming-Gateway-Autoscaling/actions/workflows/reproduce.yml/badge.svg)](https://github.com/Andy-Zyk/CSC4160-Streaming-Gateway-Autoscaling/actions/workflows/reproduce.yml)

When a streaming request waits several seconds for its first reply, would one more gateway replica help? This project measures the effect on a real Kubernetes Deployment. A controlled upstream emits five ordered server-sent events (SSE) and an end event. Each gateway has four active stream slots. The client records first content, completion and inter-chunk stalls.

| At a glance | Summary |
| --- | --- |
| **Course deliverables** | [5-page Final Report PDF](deliverables/integrated/124090902_Final_Report.pdf) · [3:57 Demo MP4](deliverables/integrated/124090902_Demo.mp4) · [English SRT](deliverables/integrated/124090902_Demo.srt) |
| **Evidence scale** | **1,013 trials / 405,744 requests** (935 Kubernetes, 30 loopback, 48 local Qwen2.5-0.5B) |
| **Headline findings** | +1 Pod adds **329.6** timely replies in burst vs. **3.2** under provider limit · Shared FIFO cuts `>10 s` waits **118 → 0** (`6.31% → 5.63%` timely) · On Qwen long outputs, a 2nd gateway moves wait upstream (**683 → <1 ms** queue, **37 → 702 ms** upstream, client p95 flat at **704 ms**) |
| **Offline check** | `uv sync --locked && uv run --locked pytest -q && uv run --locked python -m experiments.verify` |

## Integrated review

> [!IMPORTANT]
> For course submission, use only the final-report PDF and demo MP4 in `deliverables/integrated/`. Its SRT provides optional captions. Files directly under `deliverables/` archive the earlier queue study.

The [evidence guide](docs/integrated-review.md) maps every report and video claim to the measurements and explains the modeled EC2 cost windows.

To inspect the recording, run `uv run --locked python -m experiments.console`, open the [local panel](http://127.0.0.1:14163/) and choose **Replay · recovery**. Select **Confirmed / FIFO** and jump to **First scale-out**. Compare the recent maximum with the four-second median. Use **New Pod Ready** and **First use seen** to follow the extra capacity. Seek to 19 s to see which Pods still hold old work. Replay needs neither Docker nor AWS.

![Local control panel replaying the recovery run with milestone jumps](docs/assets/console-replay.png)

![Tail waits under continuing limit and Qwen 0.5B wait shift](results/p2/wait_shift.png)

Rebuild the summary chart above with `uv run --locked python -m experiments.summary_plot`.

![Five-run results and paired scale-out effects](results/overview.png)

## Real inference and cross-zone validation

Open the [offline comparison](results/p2/explorer.html) locally to compare individual request timings for one or two gateways, then explore the same-zone and cross-zone EC2 runs by seed. [Methods, outliers and reproduction](docs/p2-validation.md) explain the two distinct protocols. All verification runs without model weights, paid API calls or cloud credentials.

![Local Qwen response delivery and synthetic EC2 first-content delays](results/p2/overview.png)

## Probe feedback and capacity sweep

The [P1 study](docs/p1-experiments.md) examines **when a second gateway helps** and whether the oldest queued request should trigger a one-Pod probe. It includes a 350-trial K3s sweep, an isolated ten-seed follow-up, a 60-trial policy comparison and independent failure checks. The existing default policy is unchanged.

![Extra timely completions and scheduled Pod-seconds by load and upstream capacity](results/p1/surface/surface.png)

The age trigger improved partial recovery, but the measurement window sometimes closed before the backlog drained. Review the [seed-level results](results/p1/probe/summary.json) before selecting a policy. The [operational checks](results/p1/diagnostics/summary.json) cover real image pulls, a Pod replacement, controller restart, missing scrapes, a delayed TCP link and upstream HTTP errors.

Run `uv run --locked python -m experiments.verify` to check archived evidence without starting a cluster. The verifier rebuilds experiment summaries from stored measurements and checks that the offline P2 explorer and review inventory agree. See [reproduction commands](docs/p1-experiments.md#reproduction) for new runs.

## Queue placement study

The earlier [queue study report](deliverables/124090902_Final_Report.pdf), [demo](deliverables/124090902_Demo.mp4) and [captions](deliverables/124090902_Demo.srt) remain available for comparison. Both demonstration seeds (4701 and 4702) are excluded from the study totals.

The same 68-request admission limit applies to all fixed-budget lanes. Local routing sends each arrival directly to the least loaded Ready Pod, where the gateway waits for a slot. Shared FIFO reserves a free slot before forwarding the oldest waiting request. This is an experiment in the **runner**, with one queue per deployment. It does not change the normal Kubernetes Service into a distributed queue. Neither mode migrates active streams.

- Open the [experiment notes](docs/queue-study.md) for the paired design, measurements and limitations. The [live panel](http://127.0.0.1:14163/) needs a running local study. The [offline explorer](results/explorer.html) remains available for the previous recovery validation.
- Recompute all published Kubernetes summaries without a cloud account using `uv sync --locked`, `uv run --locked pytest -q` and `uv run --locked python -m experiments.verify`.
- After starting the local lab as described below, run `./lab.sh study-up` and `./lab.sh console`. Open the local panel, select a workload, and start a run. "Pause view" only freezes the display. "Stop arrivals" lets accepted streams drain.
- For independent measurements run `./lab.sh study D` (pilot), `./lab.sh study L1` and `./lab.sh study L2` separately. Analyze a printed run directory with `uv run --locked python -m experiments.fairness <directory>`. Use `--partial` for custom seed subsets. Runs use a dedicated queue-study namespace. Do not rebuild while a study is active.
- The [AWS guide](deploy/aws/README.md) describes the optional two-node validation and its cleanup. Running the AWS commands creates billable resources. No AWS credentials are needed for local development.

## Original results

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

## Distinguishing recovery from a surge

The optional `confirmed` policy tests a narrower hypothesis. Can the gateway confirm that first content is fast again before it releases a hold? Each gateway retains its last three first-content delays, discarding samples older than one second. Measurements start at upstream dispatch and become available while streams are still open. When the four-second median is slow, early release requires at least three recent observations across the Ready gateways, all below 160 ms, and no recent HTTP 429. Missing scrapes block the decision. The policy keeps adaptive's 24-second probe timeout, pressure override and direct scale-out on slow output. It never reads the workload or simulator state.

### Kubernetes validation on Windows

Open the [offline trace explorer](results/explorer.html) locally. Switch between Recovery and Still limited, select a seed and scrub the timeline to see decisions alongside Ready counts. The charts show the entire run and the vertical cursor indicates the selected instant. Rebuild it with `uv run --locked python -m experiments.explorer`. The [30 raw trials](results/validation/) and [summary](results/validation.json) are independent of the original 235 trials.

| Workload | Policy | Timely | First p95 | Rejected | Scheduled Pod-s |
| --- | --- | ---: | ---: | ---: | ---: |
| Recovery | Guard | 62.13% | 3.36 s | 2.56% | 110.4 |
| Recovery | Adaptive | 67.96% | 3.35 s | 2.26% | 108.8 |
| Recovery | Confirmed | 67.98% | 3.36 s | 2.28% | 114.9 |
| Still limited | Guard | 5.86% | 7.34 s | 24.18% | 22.5 |
| Still limited | Adaptive | 7.00% | 12.98 s | 19.62% | 67.8 |
| Still limited | Confirmed | 5.78% | 7.34 s | 24.18% | 22.5 |

Across five seeds (4301–4305), confirmed gained one timely completion over adaptive in recovery. It requested four Pods 0.55–0.57 s after the scheduled recovery. All four became Ready another 1.49–2.54 s later. Under continuing limits, confirmed stayed at one Pod. It used 67% fewer scheduled Pod-seconds than adaptive and rejected 12 more arrivals per run. The lower p95 partly reflects which requests survived admission. These measurements used a single Linux x86-64 Docker Desktop node with 16 CPUs and about 15 GiB of RAM. The 15,780 arrivals produced 14,606 completions and 1,174 queue rejections.

Recompute with `uv run --locked python -m experiments.evaluate --input results/validation --output results/validation.json`.

### Loopback comparison

![First-content observations and paired Windows trials](results/windows/comparison.png)

In all five recovery trials, confirmed requested four gateways 0.44–0.46 s after the scheduled change. Its timely fraction (74.65%) was nearly identical to adaptive's (74.63%). Under continuing limits, adaptive requested four gateways in every trial and confirmed stayed at one. Mean per-run first-content p95 among successful requests fell from 11.04 s to 7.35 s, but rejections rose from 19.77% to 24.33% and the timely fraction fell from 6.54% to 5.70%. The admission budget grows by four active slots per enabled gateway. Keeping one gateway excluded 12 additional arrivals per trial. The latency change therefore includes a change in which requests completed.

These are **separate Windows loopback measurements**. Each lane has a dedicated upstream and four prestarted gateway processes. The controller changes which processes accept new work. Existing streams continue. Enabled gateway-seconds measure routing eligibility only. These trials do not measure Kubernetes startup, resource savings or HPA behavior. The two scenario batches overlapped on one host. Each used five paired seeds (4301–4305) with the original open-loop schedules and complete-delivery check.

### Run on Windows without Docker

Use PowerShell with uv from the repository root. Each run requires a new output directory. The first command runs both scenarios and prints target changes as they happen. To keep the virtual environment outside a synced folder, set `$env:UV_PROJECT_ENVIRONMENT = "$env:LOCALAPPDATA\uv\envs\csc4160-gateway-57f9933"` first.

```powershell
uv run --locked python -m experiments.local --output results/demo-local
uv run --locked python -m experiments.evaluate --input results/demo-local
```

To recompute the figure directly from the saved trials, run `uv run --locked python -m experiments.compare`. To collect another five-seed comparison, use the following commands.

```powershell
uv run --locked python -m experiments.local --output results/recheck/mixed --scenarios mixed --seeds 4301 4302 4303 4304 4305
uv run --locked python -m experiments.local --output results/recheck/persistent --scenarios persistent --seeds 4301 4302 4303 4304 4305
uv run --locked python -m experiments.compare --dir results/recheck
```

After rebuilding the Kubernetes lab with `./lab.sh up`, use `./lab.sh replicate --lanes guard adaptive confirmed --scenarios mixed persistent --seeds 4301 4302 4303 4304 4305` for the corresponding cluster experiment. Supply its printed directory as `--input` to `experiments.evaluate` with the same lanes, scenarios and seeds. The default replication run still selects the original three policies.

## Run the system locally

Use Docker with Linux containers, Bash, Python 3.13 and [uv](https://docs.astral.sh/uv/). The measured node used the official K3s binary and offline images packaged locally. The launcher uses the matching upstream K3s image. The reference host provided Docker with 10 logical CPUs and about 8 GiB of RAM. The launcher creates a privileged K3s container named `csc4160-lab` and a dedicated Docker volume. It invokes the node's own kubectl. All three published ports bind to localhost. The lab uses synthetic data and needs no model credentials or GPU.

```bash
uv sync --locked
uv run --locked pytest -q
./lab.sh up
./lab.sh status
curl -N 'http://127.0.0.1:14162/stream?rid=example'
```

On Windows, Docker Desktop must be running in Linux container mode. In PowerShell, use `& 'C:/Program Files/Git/bin/bash.exe' ./lab.sh up` and substitute `status`, `demo`, `replicate`, `drain` or `stop` for the last argument. The launcher calls the standalone kubectl and ctr executables in the official K3s image and disables Git Bash path rewriting.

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

For new measurements use `./lab.sh run` for the original seven lanes, then `./lab.sh replicate` for the three-lane follow-up. Each command prints its output directory. Use the printed directory as `--input` and a new file as `--output` when running the analyzer. A short demonstration can use `./lab.sh run --seeds 5555 --scenarios burst`. Pass the same filters to the analyzer for partial experiments. To sample HPA and node utilization in another terminal, run `uv run python experiments/observe.py --container csc4160-lab --output /tmp/node-samples.jsonl` and interrupt it after the run.

For a lightweight HTTP check outside Kubernetes, use `uv run --locked python -m experiments.benchmark --smoke`. It launches separate local processes, reserves a fresh `results/smoke` directory and checks that all 64 measured request IDs succeeded at the client, gateway and provider. A rerun requires a fresh directory. Preserve any previous capture first.

The gateway, load generator and smoke test share a [synthetic SSE parser](src/synthetic.py). Each event carries one JSON data line. Delivery requires integer indices 0 through 4 in order and a single `done` event with an empty object. The parser timestamps complete events at the blank line. Malformed streams and missing terminators count as truncated, even on clean HTTP EOF. The gateway exposes the recent incomplete count as `gateway_incomplete_4s`. Historical trials retain their original timings and source fingerprints. The [model protocol](docs/p2-validation.md#definition-of-delivery) uses its own parser.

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
| confirmed | Optional follow-up policy requiring recent fast first chunks to override a stale delay signal |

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
