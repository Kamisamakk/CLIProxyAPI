# WorkBuddy Rust Bridge

**2.0.5** · [First-turn results](FIRST_TURN_CN.md) · [Follow-up latency breakdown](FOLLOWUP_CN.md) · [Windows x64](https://github.com/Kamisamakk/CLIProxyAPI/releases/latest) · [中文说明](README_CN.md) · [Provider setup](PROVIDERS_CN.md) · [Architecture](ARCHITECTURE_CN.md) · [Benchmark report](NETWORK_CN.md)

One Rust process exposes Chat Completions on `127.0.0.1:8318`. The default Codex adapter keeps session-owned WebSockets and verified incremental context. Optional OpenAI-compatible endpoints use explicit model names and independent HTTP pools. WorkBuddy authorizes and executes tools.

## Cancelled turns · 2.0.5

On the Codex route, a cancelled turn can leave an empty assistant message containing only partial reasoning. The bridge skips this placeholder when there is a later user message. Tool calls, results and visible messages retain their original order. A local 422 now logs a static rejection reason and item counts.

## WorkBuddy compatibility · 2.0.4

The Codex route accepts WorkBuddy message metadata and display annotations on text blocks. These fields do not change the history proof or tool delivery key. An explicit reasoning effort of `none` becomes `low` when the tool list is absent or empty. Other efforts and the default service tier are unchanged.

[Validation and disconnect diagnostics](USAGE_CN.md#消息兼容和断线排查) · [Loopback checks](bench/guard_local.py)

## First-turn study · 2.0.3

Median time to first text across two matched groups. GPT-6.3 Astra, max reasoning and the default tier on the same account and proxy. Native thread preparation is measured separately. Native Codex adds internal tools and environment context to the same logical task.

| Client inventory | Rust 2.0.3 | Native Codex CLI 0.177.4 |
|---|---:|---:|
| No client tools | 3.850 s | 3.091 s |
| Same lookup function | 2.636 s | 2.270 s |

2.0.3 preserves verified continuations across equivalent default options. With explicit auto and an empty tool list on turn one and implicit defaults on turn two, follow-up JSON dropped from 53,734 to 874 bytes on loopback. No synthetic tools or additional warm-up calls are enabled in production.

[First-turn report](FIRST_TURN_CN.md) · [43 trials](bench/results/v2.0.3/ablation.csv) · [10 verification requests](bench/results/v2.0.3/acceptance.csv)

## Go vs. Rust vs. native Codex · 2.0.2

Four matched pairs per client on Windows x64, using the same account, GPT-6.3 Astra, max reasoning, default tier and local proxy. Latencies are medians. The first return measures the first downstream bytes on the model tunnel. Native thread setup is timed separately.

| Metric | Go wb8 | Rust 2.0.2 | Native Codex 0.177.4 |
|---|---:|---:|---:|
| First text, new session | 5.733 s | 4.787 s | **2.288 s** |
| First return through proxy, follow-up | 496 ms | **349 ms** | 374 ms |
| First text, follow-up | **2.186 s** | 2.209 s | 2.272 s |
| Reported server total, follow-up | 1.917 s | **1.890 s** | 1.903 s |
| Peak sampled working set | 53.37 MiB | **14.94 MiB** | 129.75 MiB |
| CPU time across 8 requests | 109.4 ms | **62.5 ms** | 328.1 ms |
| Correct tasks | 8/8 | 8/8 | 8/8 |

Rust follow-up latency was 23 ms above Go. Native Codex delivered the first text in a fresh session about 2.50 s sooner than Rust. Compression reduced transmitted bytes at a CPU cost. Native Codex adds its own tools and environment. Four groups cannot establish a general ranking.

[Proxy and first-frame timing](NETWORK_CN.md) · [Run data](bench/results/v2.0.2/proxy.csv) · [Earlier tool comparison](BENCHMARKS_CN.md)

## Build and run

Use Rust 1.95+ and a platform linker. The default route reads local client keys and an authorized Codex login from a CLIProxyAPI-compatible setup. Renew the login manually. Set `WB_RS_PROVIDERS` to your own copy of the [example](examples/providers.example.yaml) to enable other models. Set `codex: false` for a Chat-only installation.

```powershell
cargo test --release --locked
cargo build --release --locked
.\target\release\workbuddy-rs.exe
```

Point WorkBuddy at `http://127.0.0.1:8318/v1/chat/completions` with a local client key. Keep the conversation ID stable and reuse the same idempotency key for retries of one submission. Validated tool batches use a 15-minute durable deduplication window. External side effects still require application-level idempotency.

## Source map

[Entry point](src/main.rs) · [Model catalog](src/catalog.rs) · [Scheduler](src/engine/) · [Providers](src/providers/) · [Shared events](src/core.rs) · [Chat rendering](src/api/render.rs) · [Sessions and receipts](src/state/)

[Python clients](bench/) are optional test utilities. The server has no Go or Python runtime dependency. [Go wb8 branch](https://github.com/Kamisamakk/CLIProxyAPI/tree/codex/workbuddy-next) · [MIT license](LICENSE)
