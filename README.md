# WorkBuddy Rust Bridge

**2.0.1** · [Follow-up latency breakdown](FOLLOWUP_CN.md) · [Windows x64](https://github.com/Kamisamakk/CLIProxyAPI/releases/latest) · [中文说明](README_CN.md) · [Provider setup](PROVIDERS_CN.md) · [Architecture](ARCHITECTURE_CN.md) · [Benchmark report](BENCHMARKS_CN.md)

One Rust process exposes Chat Completions on `127.0.0.1:8318`. The default Codex adapter keeps session-owned WebSockets and verified incremental context. Optional OpenAI-compatible endpoints use explicit model names and independent HTTP pools. WorkBuddy authorizes and executes tools.

2.0.1 reduces duplicate work, response copies and idle handshakes. In four new pairs, follow-up text arrived in 2.79 s on Rust and 2.13 s on Go. Rust and the local test client accounted for about 1.14 ms outside the upstream wait. The three-client table below covers 2.0.0.

## Go vs. Rust vs. native Codex · 2.0.0

Three matched groups on Windows x64, using the same account, GPT-6.3 Astra, max reasoning and the default tier. Latencies are medians.

| Metric | Go wb8 | Rust 2.0.0 | Native Codex CLI 0.177.4 |
|---|---:|---:|---:|
| First text in a new conversation | 3.51 s | **2.30 s** | 2.97 s |
| First text on follow-up | **2.25 s** | 2.55 s | 3.93 s |
| First complete tool call | 3.57 s | **2.74 s** | 3.06 s |
| Last tool call to completion | 3.06 s | 3.84 s | **1.82 s** |
| Full two-tool task | 6.63 s | 6.59 s | **5.15 s** |
| Peak sampled working set | 78.18 MiB | **16.14 MiB** | 166.47 MiB |
| CPU time across 9 tasks | 78.1 ms | **46.9 ms** | 281.3 ms |
| Correct tasks | 9/9 | 9/9 | 9/9 |

Rust reached first text 34% sooner and the first tool call 23% sooner than Go. Full task medians were 40 ms apart. Go was faster on follow-ups and after tool calls. Across three tool tasks Rust took 4.97 s longer than native Codex after the last call. The difference in reported server time was 4.86 s. Native Codex adds its own tools and environment. Three samples per scenario cannot establish a general ranking.

[Chart and method](BENCHMARKS_CN.md) · [27 measurements](bench/results/go-rust-codex.csv) · [Tool handoff timing](bench/results/tool-handoff.csv)

## Build and run

Use Rust stable and a platform linker. The default route reads local client keys and an authorized Codex login from a CLIProxyAPI-compatible setup. Renew the login manually. Set `WB_RS_PROVIDERS` to your own copy of the [example](examples/providers.example.yaml) to enable other models. Set `codex: false` for a Chat-only installation.

```powershell
cargo test --release --locked
cargo build --release --locked
.\target\release\workbuddy-rs.exe
```

Point WorkBuddy at `http://127.0.0.1:8318/v1/chat/completions` with a local client key. Keep the conversation ID stable and reuse the same idempotency key for retries of one submission. Validated tool batches use a 15-minute durable deduplication window. External side effects still require application-level idempotency.

## Source map

[Entry point](src/main.rs) · [Model catalog](src/catalog.rs) · [Scheduler](src/engine/) · [Providers](src/providers/) · [Shared events](src/core.rs) · [Chat rendering](src/api/render.rs) · [Sessions and receipts](src/state/)

[Python clients](bench/) are optional test utilities. The server has no Go or Python runtime dependency. [Go wb8 branch](https://github.com/Kamisamakk/CLIProxyAPI/tree/codex/workbuddy-next) · [MIT license](LICENSE)
