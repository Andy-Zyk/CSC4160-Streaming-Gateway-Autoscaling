# Who benefits when a new Pod becomes Ready?

The benchmark sends synthetic HTTP streams to actual Kubernetes deployments. A connection stays on its original Pod once forwarded. An idle replica can immediately serve a new arrival while earlier requests are still queued on another Pod. We varied the location of the queue while keeping the admission rule and scaling policy explicit.

## Results

The new study includes 180 deployment trials and 102,960 arrivals. It is separate from the original main, follow-up and Windows validation suites. Each row below represents five seeds. The percentages use **all** arrivals, including rejections. Tail percentiles are means of the per-run percentiles of successful streams. Counts are sums.

| Continuing limit, Adaptive, cap 68 | First p95 | Over 10 s | Rejected | Timely | First-content reversals |
| --- | ---: | ---: | ---: | ---: | ---: |
| Local K3s, Pod queue | 10.96 s | 118 | 320 | 6.31% | 11,075 |
| Local K3s, shared FIFO | 7.32 s | 0 | 320 | 5.63% | 200 |
| EC2, Pod queue | 9.96 s | 36 | 321 | 6.24% | 6,685 |
| EC2, shared FIFO | 7.35 s | 0 | 323 | 5.48% | 161 |

A reversal is a pair of completed streams for which the later arrival received first content earlier. FIFO orders **dispatch**. Already active streams, independent Pod scheduling and service delays can still produce response reversals. The number of comparable pairs changes with admission and failures. No causal inference about all users follows from this count alone.

- In the local fixed-budget comparison, both routes rejected 64 arrivals in each of five runs. Mean first p95 fell in every pair. The shared queue traded 9 timely completions out of 1,315 arrivals for fewer extreme waits. In the dynamic-budget lanes the corresponding first p95 values were 12.62 and 8.66 seconds.
- In L2 the provider either recovered or remained capped at 15 s with exactly the same arrivals. Under continued limits, Adaptive with Pod queues had 103 timeouts versus zero with FIFO. Timely share also fell from 3.55% to 1.34%. An unusually slow deployment in recovery run 4512 took 16.78 s from the Adaptive local-queue decision to first observed additional Ready capacity. That trial remains in the analysis.
- On EC2 the second gateway delivered 244.2 extra timely replies on average during bursts (221 to 298), versus 2.8 (2 to 3) under a continuing capacity limit. The comparison uses only arrivals scheduled from the scale request onward. The original local result was 329.6 versus 3.2. Hardware, host sharing and startup times differ across studies.
- All of these providers were synthetic. A single runner implements dispatch for each experimental lane. The public streaming Service retains the original path. Reducing scheduled Pod-seconds measures allocation, not a corresponding reduction in the EC2 bill.

## Reproduce the analysis

Run `uv run --locked python -m experiments.verify` at repository root. It checks the three historical summaries, the new archive identities, file hashes, schedules, complete SSE outcomes, admission accounting, routing order and all four new summaries. To inspect one batch run `uv run --locked python -m experiments.fairness results/paired/L1`. Supply a new path with `--output` to write an independent JSON summary.

| Batch | Deployment trials | Arrivals | Comparison |
| --- | ---: | ---: | --- |
| [L1](../results/paired/L1/summary.json) | 80 | 42,080 | 2 policies × 2 budgets × 2 queues × recovery or persistent limit × seeds 4501–4505 |
| [L2](../results/paired/L2/summary.json) | 40 | 31,560 | Fixed cap, matched arrival schedules, only the upstream switch differs, seeds 4511–4515 |
| [A1](../results/paired/A1/summary.json) | 40 | 21,040 | Fixed-cap subset of L1, same seeds on EC2 |
| [A2](../results/paired/A2/summary.json) | 20 | 8,280 | One versus plus, burst or limited, seeds 4161–4165 |

A paired contrast changes a single configuration dimension at a time. The key names state the subtraction order. Array positions correspond to the manifest seed list. L2 also reports recovery minus no recovery for each identical configuration. Five trials describe variation on those seeds. The runs share hosts and are not independent requests for a statistical test.

## Implementation and audit

1. [Dispatcher](../src/dispatch.py) maintains an event-loop-local FIFO and an in-flight counter per Pod. The budget is either 68 total admitted requests or 64 plus four per Ready Pod. A shrinking budget pauses admissions. No accepted streams are evicted. Local routing chooses immediately, whereas FIFO reserves at most four slots per Ready Pod before waking waiters. Exit and cancellation release reservations.
2. [Runner](../src/lab.py) timestamps the real arrival before entering either queue. The 20 s timeout, first content and completion include the ingress wait. The service reports its own local waiting duration in an HTTP header. This duration comes from the gateway clock. Do not sum absolute clocks from different machines.
3. [Controller](../src/control.py) uses one ledger for assigned and waiting requests in both new modes. Pod counts and entrance backlog are never added twice. The policy cannot read the scenario or the upstream service configuration. Incomplete scrapes skip decisions. The observation interval is about 0.5 s. Ready and first assignment are separate events.
4. [Study runner](../src/study.py) resets counts, expires old observations, synchronizes the start, and saves the planned switch and actual send/acknowledgement times. One file lock per runner prevents concurrent studies. Batch D is excluded from formal results.
5. [Analyzer](../experiments/fairness.py) reports first-chunk reversals, dispatch reversals, completion counts, p50/p95/p99, arrival lag, scheduled Pod-seconds and observed startup stages. The old-request cohort includes admitted requests that have not yet received a first chunk at the first scheduled phase boundary or the first scale decision. Missing decisions yield no decision-based cohort. Failed requests remain in the counts.

The frozen runtime is commit `bb80bc4305454cceac40fec514dc67074905c022`. All four raw manifests carry the same image tag and source hashes. The subsequent interactive controls add a stop signal for live demonstrations. To reproduce the measured code exactly use that commit's runtime files with the final analysis tools. See [provenance](../results/paired/provenance.json) and [AWS operations](../deploy/aws/README.md).

## Demonstration

Use the [live console](http://127.0.0.1:14163/) after `./lab.sh study-up` and `./lab.sh console`. Select Still limited first. Compare the two Adaptive rows as new Pods become Ready. Then run Recovery and observe Confirmed's decision. Use `./lab.sh drain` for an independent check with 20 active or queued streams on each of two Pods. Keep the lab running until a test drains.

The live UI accepts three traffic presets and a scale-in test. The latter runs in the dedicated study namespace on the Adaptive Pod-queue lane, with the same exclusive runner lock. It starts 40 streams as one batch and drains automatically. The separate CLI check uses the main lab's plus lane. Reloading the page reconnects to the event stream. For traffic runs, stopping arrivals lets admitted streams finish. Interrupted runs are excluded from analysis. Exports contain observations, outcome counts and, on completion, the raw file names relative to the runner's temporary directory.

The [integrated review](integrated-review.md) explains timeline playback. The original [archive viewer](../results/explorer.html) remains available for the earlier validation.
