# Rust 1.0.0, Go wb8 and native Codex

[54 measurements](go-rust-codex.csv) · [Release](https://github.com/Kamisamakk/CLIProxyAPI/releases/tag/workbuddy-rs/v1.0.0)

![Go, Rust 1.0.0 and native Codex compared across five latency measures](go-rust-codex.svg)

| Windows x64 | Go wb8 | Rust 1.0.0 | Codex CLI 0.177.4 |
|---|---:|---:|---:|
| First text | 5.28 s | 5.79 s | 2.91 s |
| Follow-up text | 2.55 s | 2.27 s | 2.26 s |
| First tool call | 3.24 s | 2.99 s | 3.07 s |
| Last tool call to completion | 1.75 s | 3.60 s | 2.31 s |
| Full two-tool task | 5.04 s | 6.69 s | 5.30 s |
| Peak sampled working set | 74.66 MiB | 15.77 MiB | 167.98 MiB |
| Correct tasks | 18/18 | 18/18 | 18/18 |

Two sets of three matched groups used GPT-6.3 Astra, max reasoning, the default service tier and a shared login. The Go and Rust test builds used temporary, read-only login adapters. We ran the Go server on an isolated loopback port, with an in-memory test credential and an isolated state directory. Native Codex supplied additional environment and tool context. Each group used 1,800 synthetic rows, a follow-up and a separate pair of concurrent lookups. Seeds were 26122241 and 26122257. The second block reversed the client rotation. Time starts at submission, excluding native thread setup and UI work. Memory covers bridge processes or the dedicated native app-server job. Each latency is a separate median of six observations.

A local build overlapped part of the first block. For the second block alone, the two-tool medians were 4.99 s for Go, 5.76 s for Rust and 5.41 s for Codex. Each client finished the full tool task first in two of the six groups overall. None of these measurements establishes a general speed ranking.
