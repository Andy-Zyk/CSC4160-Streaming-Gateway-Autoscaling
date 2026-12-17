# How much time does an extra Pod have to help?

The capacity sweep isolates one scale request. A second experiment asks whether a controller can act on queue age when fresh responses improve but still miss the original threshold. The remaining checks distinguish startup, network delay, upstream errors and controller recovery. All new measurements used **local hardware**, with real HTTP/SSE streams and a simulated provider. The EC2 data in the queue study belongs to the previous phase.

## Capacity sweep

![Incremental timely replies per 100 post-decision arrivals and extra scheduled Pod-seconds](../results/p1/surface/surface.png)

Each cell compares one fixed Pod with a deployment requesting a second Pod at the first eligible control tick at or after 4 seconds. Both use shared FIFO and a limit of 68 outstanding requests. A 4 s warm-up at 5 requests/s precedes 12 s at the column rate. The provider has the row's number of slots. Its first chunk and four successive gaps each take 40 ms. Each gateway Pod can serve four streams.

For every seed, subtract timely completions in the fixed lane from timely completions in the step lane, counting only arrivals scheduled from the actual decision onward. Divide by the number of such arrivals and multiply by 100. Rejections remain in the denominator. A completion counts only if the first chunk arrived within 500 ms (including the FIFO wait) and all five chunks and the end event arrived correctly. The right panel integrates the difference in scheduled capacity over the entire runs, including drain. It does not measure a bill.

- The [350 trials](../results/p1/surface/summary.json) cover 35 combinations with five seeds each (4601–4605). Of 115,000 arrivals, 81,559 completed and 33,441 exceeded admission capacity. Seed 4600 was reserved for the 3 × 3 pilot.
- At 30 requests/s and eight upstream slots the five gains were 82.50, 70.03, 54.49, 0.00 and 0.86 per 100. The mean was 41.58. First observed extra capacity arrived 2.0, 2.6, 3.1, 8.6 and 6.5 s after the request. Earlier service and greater gains coincided in these pairs. These observations alone cannot identify a causal startup penalty.
- At 60 requests/s, two gateways with eight combined stream slots can serve at most about 40 requests/s under ideal timing. The second Pod can finish more streams while adding almost no replies within the deadline. Inspect both the completion counts and the timely metric.
- Fourteen isolated deployments shared one node per capacity block. Separate startup fixtures shared the Docker host during part of this sweep. The largest per-run p95 issue lag was 35.8 ms. Two scale requests had no second Ready observation before the run ended. Both remain in the data with a null readiness delay.

For a [post-hoc check](../results/p1/focus/summary.json) I selected the 30/s, eight-slot cell because it had a wide range. Ten new seeds (4901–4910) ran one pair at a time without the other twelve sweep lanes or the startup fixtures. Each pair gained between 57.24 and 79.67 timely completions per 100 eligible arrivals. The mean was 64.95 (paired bootstrap interval 60.82–69.33) for 6.59 extra Pod-seconds. First observed extra capacity arrived 0.97–1.95 s after the request. This changes both the host load and the seeds. The follow-up demonstrates sensitivity to the test environment, not an independent estimate for the entire grid.

## Age-triggered probes

[Source](../src/probe.py) · [60 held-out trials](../results/p1/probe/summary.json)

The controller observes only current gateway and dispatcher measurements. It first applies the existing Confirmed checks for healthy first chunks, pressure, throttling and scale-in. When a hold is active, two successive decisions with at least 350 ms of waiting and three or more fresh first chunks whose maximum is in [160, 220) ms allow a one-Pod probe. HTTP 429 prevents that probe. The original 24 s timeout still permits a bounded step when fresh evidence is absent.

The pre-probe baseline counts timely completions in the preceding two seconds. The measurement starts at the first complete observation of a newly Ready Pod having received work. After two more seconds, the archived policy expands to the concurrency target on any positive difference in goodput. This zero margin tests whether the smallest observable gain can help a short recovery. One additional completion in a two-second window gives +0.5 requests/s, even when timing jitter moves a completion across the window boundary. A positive reading is descriptive. Testing a larger margin requires a separately evaluated policy.

The eight-second assignment timeout is measured from the scale request. The controller checks it only at a decision with the desired number of Ready Pods and complete telemetry. On that tick an observed new assignment takes priority, even after a slow rollout. If the Pod is still unused and eight seconds have elapsed, the result is unknown. A flat or inconclusive assessment starts a six-second cooldown. Missing telemetry invalidates a pending measurement immediately. No new arrivals, too few fresh samples or a large increase in observed provider delay also prevent a gain. The decision uses current observations only.

All four variants start with one Pod, FIFO and the same fixed budget. Each provider initially limits concurrency to four, delays the first chunk by 240 ms and emits subsequent chunks at 50 ms intervals. Arrivals start at 10/s for 8 s. Partial and capped both switch to 16/s for 22 s and 180 ms first chunks with 40 ms gaps. Only partial restores provider capacity to 64. Relief switches to 24/s for 14 s with healthy service. The development seed 4800 is excluded.

| Timely share over five seeds (4801–4805) | Confirmed | Age + feedback | No age trigger | No feedback |
| --- | ---: | ---: | ---: | ---: |
| Partial | 5.09% | 46.48% | 4.95% | 51.67% |
| Still capped | 5.14% | 5.09% | 5.14% | 4.95% |
| Full relief | 54.66% | 53.17% | 53.70% | 55.14% |

The early probe triggered in every partial run. In all five, the first short measurement was flat, even though the full run gained 41.39 percentage points against Confirmed. The version without feedback used 66.34 Pod-seconds per run versus 50.78 for the full variant, but delivered 5.19 more timely replies per hundred. The fixed two-second window can end before queued work drains. Under continued limits the full variant spent 17.33 more Pod-seconds than Confirmed with little change in timely share.

**Decision:** keep this policy opt-in. Under full relief its observed timely fraction was 1.49 points below Confirmed, outside the one-point tolerance. Both saw the normal recovery path, so that difference is not evidence that an early probe harmed those runs. A longer evaluation window should be tested independently before changing the default.

Intervals in the JSON are descriptive, not simultaneous or confirmatory. We resample the vector of paired seed differences with replacement 10,000 times using RNG seed 4160, reporting the 250th and 9,750th ordered means. The same seed appears in both members of each pair. The original values and ranges accompany the intervals. We do not resample individual requests.

## Startup and failure checks

See [diagnostic results](../results/p1/diagnostics/summary.json). The scale-from-zero experiment uses a separate disposable K3s node, a read-only OCI registry fixture on that node's loopback interface, and one gateway deployment. The same image digest is checked within each pair. Kubernetes pull events distinguish an actual image transfer from a cache hit. At 8 requests/s, demand starts alongside the scale command. Prefixes at 3, 10 and 30 s refer to one 240-request trace, not three independent experiments.

- The first three fresh nodes included network bootstrap. Cold rollout took 22.24, 48.88 and 26.19 s, versus 2.03, 3.81 and 1.96 s warm. One cold trial served no requests in 30 s. The first run reported a sandbox creation failure before the network was available. We retain these records separately.
- In the [additional pair](../results/p1/diagnostics/ready.json), the runner waited for CoreDNS first. Cold pull took 4.07 s. Cold/warm rollout took 6.23/1.24 s. First content arrived at 6.60/2.42 s. Timely counts were 0/5, 28/61 and 188/221 at 3, 10 and 30 s. One pair cannot establish a general cold-start distribution. Host-observed rollout and client times are measured separately. Pod lifecycle timestamps have coarser precision.
- A forced replacement of that fixture's only Pod at 4 s resulted in 222 completed streams, 11 connection errors and 7 timeouts. The first successful request sent after the last failing send was about 2.63 s after the disruption command. This is a sampled client recovery measure, not an exact outage duration.
- A separate [controller process check](../results/p1/diagnostics/controller.json) injected two fully missed cycles and one partial scrape on an idle two-Pod lane. No scale-in occurred on incomplete data. The first process terminated before the second began, under one runner lock. The restarted controller observed one Ready Pod after about 10.22 s. This does not test high availability or overlapping leaders.
- In the [loopback relay check](../results/p1/diagnostics/link.json), a TCP proxy delayed only response bytes. A fixed 160 ms threshold held even a healthy provider at 150 and 300 ms injected delay. A separate healthy window calibrated the threshold by adding the excess median over 40 ms, capped at 300 ms. With identical hypothetical demand of twelve requests, the calibrated decision expanded on all four healthy windows and held on all four limited windows. These are offline decisions on observed data, not cross-zone network measurements. Four of eight requests hit 429, all eight hit 503 in the outage stage and all eight succeeded after recovery. Both failure codes were recorded separately from the gateway's 502.

## Reproduction

Run in Bash from the repository root. Use an already running local lab or follow the [local setup](../README.md). The study uses a separate namespace on the existing Docker node. Do not run a rollout while a block is active.

```bash
uv sync --locked
uv run --locked pytest -q
uv run --locked python -m experiments.verify
uv run --locked python -m experiments.p1_plot
./lab.sh p1-up
./lab.sh p1 pilot
./lab.sh p1 surface
./lab.sh p1 tune
./lab.sh p1 probe
./lab.sh p1 focus
./lab.sh p1-restart
```

For a new run use `uv run --locked python -m experiments.p1 <printed-run-folder> --save` to create a summary there. The verifier refuses missing pairs, changed checksums, mismatched schedules and invalid FIFO ledgers. The synthetic schedules and seed lists live in [src/p1.py](../src/p1.py). Ruff was a one-time local check on the new Python modules. The offline CI runs the locked tests, evidence verifier, figure renderer and Bash syntax check.

Use `uv run --locked python -m experiments.perturb <new-json-file>` for the loopback checks. For a fresh startup check use `uv run --locked python -m experiments.startup <local-study-image> <new-directory> --pairs 1`. The image is the tag from the latest p1-up build. This command needs Linux Docker on amd64 and starts a temporary privileged K3s container. It intentionally terminates only its own disposable test Pod and removes its own containers on exit. The current fixture always waits for CoreDNS. No cloud credentials are required.

To print the startup and disruption measurements from one fresh pair, run `uv run --locked python -m experiments.diagnostics <new-directory>/pair-0.json`.
