# WorkBuddy Rust Bridge

**1.2.0** · [Windows x64](https://github.com/Kamisamakk/CLIProxyAPI/releases/latest) · [中文说明](README_CN.md) · [单进程架构](ARCHITECTURE_CN.md) · [三端对比报告](BENCHMARKS_CN.md) · [Run data](bench/results/go-rust-codex.csv)

A single Rust process serves WorkBuddy on `127.0.0.1:8318` and connects directly to Codex. Each conversation and agent has a separate ordered lane. WorkBuddy controls tool permissions and execution.

## Go vs. Rust vs. native Codex

Three matched groups per client on Windows x64. GPT-6.3 Astra, max reasoning, default tier. Times are medians.

| Metric | Go wb8 | Rust 1.2.0 | Native Codex CLI 0.177.4 |
|---|---:|---:|---:|
| First text, new conversation | 6.34 s | 4.55 s | **2.54 s** |
| First text, follow-up | 2.09 s | **1.99 s** | 2.33 s |
| First complete tool call | 3.99 s | **2.55 s** | 2.86 s |
| Last tool call to completion | 2.06 s | 2.10 s | **1.72 s** |
| Full two-tool task | 8.04 s | **5.16 s** | 5.71 s |
| Peak sampled working set | 75.79 MiB | **13.86 MiB** | 178.36 MiB |
| Correct tasks | 9/9 | 9/9 | 9/9 |

Rust delivered the first text and first tool call sooner than Go in all three groups. The median time after the last tool call was 46 ms longer than Go. Native Codex includes additional tools and environment context. CPU and memory cover each bridge process or the dedicated Codex app-server process tree. Three samples per scenario are insufficient for a general speed ranking.

[Method and chart](BENCHMARKS_CN.md) · [27 measurements](bench/results/go-rust-codex.csv) · [Local processing results](bench/results/local-processing.csv)

## Build and run

Use Rust stable and a platform linker. Prepare a local CLIProxyAPI-compatible configuration and an authorized Codex login. Run these commands from the repository root on Windows.

```powershell
cargo test --release --locked
cargo build --release --locked
.\target\release\workbuddy-rs.exe
```

Set the GPT endpoint to `http://127.0.0.1:8318/v1/chat/completions` using your local client key. Renew expired credentials with your original login tool.

## Source map

- [main.rs](src/main.rs) and [app.rs](src/app.rs) configure the runtime, listener and lifecycle.
- [api/](src/api/) handles authentication, body limits and streaming HTTP responses.
- [engine/](src/engine/) schedules request preparation, dispatch, recovery and durable delivery.
- [history.rs](src/history.rs) provides a shared canonical history scan for continuity and idempotency.
- [protocol/](src/protocol/), [transport/](src/transport/) and [events/](src/events/) translate messages, own sockets and validate upstream events.
- [state/](src/state/) isolates conversations, logins and delivery receipts.

The [Python benchmark clients](bench/) are optional. The Rust server builds and runs without Python or Go. [Go wb8 branch](https://github.com/Kamisamakk/CLIProxyAPI/tree/codex/workbuddy-next) · [MIT license](LICENSE)
