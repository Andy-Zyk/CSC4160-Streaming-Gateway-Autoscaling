# Reading the experiments

The final report, demo and optional English captions are kept in the course folder. The 4:38 demo distinguishes recorded comparisons from a normal-speed local K3s experiment. It also shows two scale-in tests, archived Qwen and EC2 measurements, and offline verification.

## Trace a claim

| Report | Measurement | Where to check |
| --- | --- | --- |
| 1–2 | Controller inputs, five-chunk success, drain on termination | [Driver](../src/lab.py), [controller](../src/control.py), [scale-in](../results/drain.json) |
| 3 | Additional timely completions after a second Pod was requested | [Original pairs](../results/formal.json), [35 cells](../results/p1/surface/summary.json), [selected cell rerun](../results/p1/focus/summary.json) |
| 4 | False recovery and the short probe window | [Follow-up](../results/replication.json), [recovery](../results/validation.json), [held-out probes](../results/p1/probe/summary.json) |
| 5 | Persistent limit under fixed admission | [Local](../results/paired/L1/summary.json), [one zone](../results/paired/A1/summary.json), [two zones](../results/p2/cross/A1/summary.json) |
| 5 | Matched EC2 step effects and model timeouts | [Placement](../results/p2/comparison.json), [model](../results/p2/model/summary.json), [repeat](../results/p2/repeat/summary.json) |

The [inventory](../deliverables/integrated/evidence.json) counts a trial once per workload, seed and configuration. It covers 935 Kubernetes trials, 30 Windows loopback trials and 48 local inference trials, totaling 405,744 requests. Matched arrivals recur across configurations. This count describes experimental volume. It does not represent independent observations or a common success rate. The simulator needs five numbered chunks and an end event. Model streams use [separate completion rules](p2-validation.md#definition-of-delivery).

In the Qwen trials the [driver](../experiments/model.py) assigns each request round-robin to one or two gateway applications fixed at trial start. Both share one four-slot inference server. These timings measure how static gateway capacity moves waiting between the gateway and the model. The dynamic scaling policies were evaluated with the simulated provider.

## Follow the recording

Run `uv run --locked python -m experiments.console`. At [the panel](http://127.0.0.1:14163/) choose a replay and press **Play** or focus the timeline and use the arrow keys. Each replay opens at its final observation. Times in the panel start at the beginning of the selected trial. Samples are ordered by elapsed time in each lane. The times in the first column are video offsets. Times in the console are relative to the selected experiment.

| Video | Source | Check |
| --- | --- | --- |
| 0:37 | [Still limited](../deliverables/integrated/recordings/limited/) | Replay, seed 4702. Each lane received 263 requests and rejected 63. Adaptive with Pod queues served 17 on time, versus 15 with FIFO. |
| 1:00 | [Recovery](../deliverables/integrated/recordings/recovery/) | Replay, seed 4702. At 19 s the Confirmed rows show 54 versus 13 waiting. At 29.78 s the Pod-queue lane requests scale-in. Final timely counts in display order are 516, 539, 516 and 511 per 789 arrivals. |
| 1:44 | Live K3s screen capture | Continuing limit, seed 4700 at normal speed. Each lane rejected 63 or 64 requests. |
| 2:14 | [Scale-in test](../experiments/drain.py) | Both the CLI and browser runs delivered all 40 accepted streams, including 20 on the retiring Pod. The [older drain replay](../deliverables/integrated/recordings/drain.jsonl) is a separate run. |
| 2:41 | [K3s trial explorer](../results/explorer.html) | Seed 4301. Compare recovery and a continuing limit. |
| 3:02 | [Model and placement explorer](../results/p2/explorer.html) | Qwen long outputs with seed 5201, followed by EC2 placement under a continuing limit. The summary uses the separate long-output repeat, seeds 5301–5303. |
| 4:04 | [Verification](../experiments/verify.py) | Check the saved experiments and explain the limits of each comparison. |

Live traffic uses seed 4700. Follow the [lab setup](../README.md) and rebuild with `./lab.sh study-up` before starting a fresh run. The timeline pauses the view only. **Stop arrivals** drains accepted requests. The scale-in preset admits a single batch and completes on its own. Losing the feed leaves the last observation marked disconnected. Replays require an explicit selection. The [queue notes](queue-study.md) describe isolation and the older archive.

Use **Inspect a lane** to jump to the first observed scaling and startup events. With **Confirmed / FIFO** in the recovery recording, the controller requests four Pods at 15.54 s and detects new capacity at 17.97 s. The 18.46 s sample contains the first assignment to a new Pod. The per-Pod list gives the actual dispatch time, which can precede that observation. A disabled jump means no matching sample was recorded. The queue charts leave gaps for incomplete measurements.

## Fixed fleet cost

The [launcher](../deploy/aws/lab.py) uses historical assumptions of $0.0418 per instance-hour, $0.005 per public IPv4-hour and $0.08 per GB-month for 20 GB per node over 720 hours. Two nodes together cost about $0.09804 per modeled hour. For each seed and workload, the lanes start together, so the estimate counts only the longest elapsed lane through drain. The denominator sums timely completions across those same lanes.

| Placement and batch | Workload seconds | Timely | Modeled USD per 1,000 timely |
| --- | ---: | ---: | ---: |
| Same zone A1 | 333.531 | 7,131 | 0.001274 |
| Same zone A2 | 252.633 | 1,823 | 0.003774 |
| Cross zone A1 | 333.623 | 7,240 | 0.001255 |
| Cross zone A2 | 252.925 | 1,795 | 0.003837 |

These workload windows exclude boot, idle gaps, failed launches, cleanup, storage outside the window, transfer, object storage and extra CPU credits. They cannot establish actual charges or remaining Learner Lab credit. The [original resource checks](../results/paired/provenance.json) and [cross-zone placement record](../results/p2/cross/topology.json) describe different deployments. Placement alone does not certify deletion. Use the [cleanup procedure](../deploy/aws/README.md) on any new deployment.

## Offline checks

```bash
uv sync --locked
uv run --locked python -m pytest -q
uv run --locked python -m experiments.verify
uv run --locked python -m experiments.release
```

The last command prints the inventory without changing the archive. It decompresses one trial at a time. The verifier compares summaries and the inventory, checks both Windows loopback groups against their paired schedules, validates the recorded workloads against their manifests, checks the final scale-in counts and matches file hashes. Text hashes use LF line endings. Pilots, interactive traffic, diagnostics and both video captures are excluded. The default check verifies repository files only. The inventory retains the recorded hashes of the three external files. To also check the PDF, MP4 and SRT, run `uv run --locked python -m experiments.verify --media-dir "/path/to/Final Project/output/Final_review"`.
