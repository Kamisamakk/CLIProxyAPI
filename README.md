# WorkBuddy Rust Bridge

**1.1.0** · [Windows x64](https://github.com/Kamisamakk/CLIProxyAPI/releases/latest) · [中文说明](README_CN.md) · [三端对比报告](BENCHMARKS_CN.md) · [Run data](bench/results/go-rust-codex.csv)

Standalone Rust service for WorkBuddy. The [Axum server](src/main.rs) listens on `127.0.0.1:8318` and [connects directly to Codex](src/transport.rs). WorkBuddy controls tool authorization and execution. The Rust build needs Cargo and a platform linker. Go is maintained on the [wb8 branch](https://github.com/Kamisamakk/CLIProxyAPI/tree/codex/workbuddy-next).

## Go vs. Rust vs. native Codex

Six matched groups per client. Windows x64, GPT-6.3 Astra, max reasoning and the default service tier. Times are medians.

| Metric | Go wb8 | Rust 1.1.0 | Native Codex CLI 0.177.4 |
|---|---:|---:|---:|
| First text, new conversation | 5.60 s | 3.86 s | **2.79 s** |
| First text, follow-up | 2.22 s | 2.69 s | **2.14 s** |
| First complete tool call | 3.99 s | **2.64 s** | 2.85 s |
| Last tool call to completed answer | 2.29 s | 2.20 s | **2.01 s** |
| Full two-tool task | 7.52 s | 5.08 s | **4.99 s** |
| Peak sampled working set | 80.35 MiB | **15.98 MiB** | 169.36 MiB |
| Correct tasks | 18/18 | 18/18 | 18/18 |

Rust delivered the first text 31% sooner than Go and finished the two-tool task 32% sooner. **Follow-up text took 0.47 seconds longer than Go.** Both bridge test builds used temporary login adapters for the same account. Native Codex included its own runtime context. Memory covers the individual bridge processes or the dedicated native app-server process tree.

[Full methodology and chart (中文)](BENCHMARKS_CN.md) · [All 54 measurements](bench/results/go-rust-codex.csv)

## Build and run

Prepare a CLIProxyAPI-compatible local configuration and an authorized Codex login. From this repository root on Windows, run the following commands.

```powershell
cargo test --release --locked
cargo build --release --locked
.\target\release\workbuddy-rs.exe
```

Set the WorkBuddy GPT endpoint to `http://127.0.0.1:8318/v1/chat/completions` and use your local client key. Renew expired logins with your original authorization tool.

## Source map

- [protocol.rs](src/protocol.rs) translates requests, verifies history and orders tool results.
- [events.rs](src/events.rs) validates upstream events and terminal tool batches.
- [state.rs](src/state.rs) owns per-session queues and persistent tool delivery receipts.
- [config.rs](src/config.rs) and [metrics.rs](src/metrics.rs) handle logins and bounded statistics.

The [Python benchmark clients](bench/) are optional. The server builds and runs without Python or Go.

[MIT license](LICENSE)
