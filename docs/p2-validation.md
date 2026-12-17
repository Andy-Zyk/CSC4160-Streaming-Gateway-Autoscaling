# Real model streams and cross-zone placement

These checks address two different questions. The loopback experiment replaces the simulated upstream with a real model. The EC2 experiment keeps the simulator and changes the placement of the gateways. Never pool request latencies or throughput across the two experiments.

[Open the offline explorer](../results/p2/explorer.html) locally to inspect every model request and matched placement contrast. [Rebuild the evidence](#offline-reproduction) without an AWS account or a model.

## Local model

One llama.cpp server ran on Windows x64 with Vulkan device selection left automatic. The host exposed an NVIDIA GeForce RTX 4070 Ti SUPER and integrated AMD graphics. This test measures end-to-end HTTP behavior on that host, not isolated GPU performance. Two fixed gateway counts, one and two, shared the same four-slot inference server. The Python benchmark hosts independent aiohttp gateway applications in the same event loop. A second application raises the gateway slot count from four to eight without adding inference capacity.

For each seed the generator issued eight requests about 10 ms apart. One-gateway and two-gateway trials ran sequentially in seeded random order. The generator uses the same prompt, order, generation seed and scheduled offsets for each matching request. It assigns requests round-robin and does not wait for earlier streams. Short prompts request an integer with a 16-token cap. Long prompts request a 400-word introduction with a 128-token cap. Mixed runs contain four of each.

The Qwen trials measure the effect of a fixed gateway slot count on delivery and waiting time. Each trial starts all gateways before the first request and keeps its round-robin assignment throughout. Evidence for controller decisions, Pod startup and dynamic routing comes from the separate K3s trials with a simulated provider.

The [initial run](../results/p2/model/summary.json) used five seeds, 5201–5205. Single short and long requests warmed up the server. The [repeat](../results/p2/repeat/summary.json) used three new seeds, 5301–5303, and added eight-request long bursts through each gateway configuration before measurement. The repeat was selected after observing stalls. Different seeds and the already-running server prevent a causal estimate of the effect of warm-up.

| Workload | Initial timely, one / two | Repeat timely, one / two | Repeat first text p95, one / two |
| --- | ---: | ---: | ---: |
| Short | 34 / 40 vs 40 / 40 | 20 / 24 vs 24 / 24 | 10,659 vs 110 ms |
| Long | 18 / 40 vs 20 / 40 | 12 / 24 vs 12 / 24 | 704 vs 704 ms |
| Mixed | 36 / 40 vs 36 / 40 | 24 / 24 vs 24 / 24 | 393 vs 219 ms |

In the repeat, the long-output p95 gateway wait fell from 683 to less than 1 ms with two gateways, while upstream first text rose from 37 to 702 ms. These are separate marginal percentiles and must not be added together. Both configurations met the target for half the long requests. Moving the wait upstream can leave the client with nearly the same delay.

**Outliers.** The initial long-output trial with one gateway and seed 5201 had four upstream timeouts. The client detected incomplete HTTP bodies. Two of the four received first text within 30 ms. Crediting those as timely would have hidden the delivery failure. The repeat had no transport failures. Seed 5303 still had four short requests with over ten seconds of waiting for upstream text. The outliers are retained and their cause has not been established.

### Definition of delivery

The [stream parser](../src/chat_stream.py) buffers SSE data lines until the event boundary. It ignores role-only and empty deltas. First text means the first nonempty content delta received by the client. The metric includes queue time. It is not the timestamp of the first internal model token. Success requires content, a finish reason of `stop` or `length`, the `[DONE]` marker and a clean HTTP end. The initial 500 ms target uses all offered requests as its denominator.

Out of 384 requests, 380 reached a valid terminator. Of these, 192 stopped naturally and 188 reached the output limit. Reaching the limit counts as protocol delivery, not a complete answer. No answer correctness claim is made. In 192 successful streams the number of nonempty events differed from the provider's completion-token count. The experiment uses the reported usage fields, never the number of SSE events. Token rate is the mean of each trial's delivered completion tokens divided by wall time through drain. Percentiles in this section pool delivered requests within one workload, gateway count and cohort. Seeds are the units of repetition.

### Optional inference run

Use [llama.cpp b13171](https://github.com/ggml-org/llama.cpp/releases/tag/b13171) and the [Qwen2.5-0.5B-Instruct GGUF release](https://modelscope.cn/models/Qwen/Qwen2.5-0.5B-Instruct-GGUF). The study used the Q4_K_M file from revision `2e50b77b0eee3083842019e257b74854323d880a`. Its SHA-256 is checked by the benchmark. Keep binaries, weights and provider logs outside the repository.

```bash
llama-server -m "$WEIGHTS" --host 127.0.0.1 --port 18162 -a csc4160-qwen \
  -np 4 -c 8192 -ngl 99 --no-webui --no-cache-prompt
```

Before collecting a new cohort, compare the running server's `GET /props` fields `model_path`, `total_slots` and `build_info` with the weights path, four slots and engine build used for the experiment. Check the total context setting against the launch command (`-c 8192`). The benchmark hashes the file passed to `--weights` and checks the server's model alias. The archived slot count and context are the operator's launch settings, and the engine and hardware labels are supplied by the operator. The archive contains no independent binding between those settings, the hashed file and the running process.

From another terminal, record the actual build and hardware. Reuse the same server for both commands. Each destination must be new.

```bash
uv run --locked python -m experiments.model results/new-model \
  --weights "$WEIGHTS" --server-build "$BUILD" --hardware "$HARDWARE"
uv run --locked python -m experiments.model results/new-repeat --repeat \
  --weights "$WEIGHTS" --server-build "$BUILD" --hardware "$HARDWARE"
```

To start a standalone relay for the same local model, use `uv run --locked python -m src.services gateway --model csc4160-qwen --upstream http://127.0.0.1:18162 --port 18163`. Send one text choice with streaming enabled to `POST /v1/chat/completions`. The default gateway without `--model` still serves the original five-chunk simulator at `GET /stream`. The local adapter forwards a JSON payload to one configured server without sending client credentials or following redirects. Stop the local inference process after the experiment.

## Matched EC2 experiment

The 60 new trials replayed 29,320 synthetic arrivals across two Availability Zones. Of these, 25,117 completed and 4,203 exceeded the queue budget. The client records showed no incomplete gateway scrapes. No placement or model experiment is counted twice.

| Workload and measure | Same AZ | Cross AZ | Cross minus same, paired 95% interval |
| --- | ---: | ---: | ---: |
| Burst, extra timely streams after the step | 244.2 | 241.0 | −3.2 [−48.2, 42.4] |
| Continuing limit, extra timely streams after the step | 2.8 | 2.2 | −0.6 [−1.0, −0.2] |
| Adaptive, persistent limit, Pod queue first p95 | 9.96 s | 9.83 s | −0.13 [−0.36, 0.06] s |
| Adaptive, persistent limit, FIFO first p95 | 7.35 s | 7.37 s | +0.02 [0.01, 0.05] s |

Differences use unrounded values. Across the five burst pairs the changes were −37, −41, +58, +65 and −61 timely replies. The large benefit of scaling on a healthy burst appeared in both placements. These data do not establish that moving the gateway to another zone made scaling less effective. Under sustained limits, FIFO again lowered tail delay but served fewer requests within 500 ms. Cross-zone timely shares were 6.16% with Pod queues and 5.40% with FIFO.

The first attempt ended before the gateway joined the cluster. It produced no measurements. The retry staged a checksum-verified K3s release in the private study bucket before provisioning. Both sets of temporary resources were scoped to their respective run identifiers.

The previous [same-zone trials](../results/paired/provenance.json) used two t3.medium instances in us-east-1a. The new [placement audit](../results/p2/cross/topology.json) joins the actual running EC2 Availability Zones to the runner and Pod placement records. The control node, clients and provider stay in us-east-1a. The gateways run in us-east-1b. The cloud runs used the original archived simulator image, verified by SHA-256, rather than the local model. They share seed lists, workloads, code hashes, strategy names, queue modes and limits with the earlier A1 and A2 trials.

The two deployments ran at different times on different virtual machines. Each has one gateway worker. CPU scheduling, startup delays and network paths can all vary. These are deployment-level differences, not a direct estimate of inter-zone network latency. In particular, the number of post-decision arrivals can differ when controllers issue the step at different times. The [comparison](../results/p2/comparison.json) reports absolute gains and gains per 100 eligible arrivals.

Intervals resample five paired **seed differences** with replacement, using 10,000 draws and random seed 4160. They describe the observed variation in this small sample. They do not adjust for trying multiple workloads. The EC2 first-content p95 is a mean of trial p95s over successful requests. Rejections remain in the timely denominator. See [AWS instructions](../deploy/aws/README.md) for the optional, billable deployment.

## Offline reproduction

```bash
uv sync --locked
uv run --locked python -m pytest -q
uv run --locked python -m experiments.verify
uv run --locked python -m experiments.p2_plot
uv run --locked python -m experiments.p2_explorer
```

The verifier reconstructs both local model summaries from request logs and verifies every EC2 compressed trial before pairing. It checks all historical studies and regenerates the HTML in memory to catch drift. Neither the offline commands nor CI invoke a model, start Docker or access AWS. Use `python -m experiments.p2 --save` only to intentionally regenerate the P2 summaries after reviewing fresh measurements.
