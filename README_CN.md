# WorkBuddy Rust Bridge

**2.0.1** · [续轮首字分段报告](FOLLOWUP_CN.md) · [Windows x64 下载](https://github.com/Kamisamakk/CLIProxyAPI/releases/latest) · [使用说明](USAGE_CN.md) · [供应商配置](PROVIDERS_CN.md) · [架构图](ARCHITECTURE_CN.md) · [三端报告](BENCHMARKS_CN.md) · [English](README.md)

一个 Rust 进程在 `127.0.0.1:8318` 为 WorkBuddy 提供 Chat Completions 接口。默认直连 Codex，保留 WebSocket 长连接、上下文增量和工具续接。可按模型名显式接入其他 OpenAI 兼容服务。WorkBuddy 负责工具授权和执行。

2.0.1 减少重复解析、响应复制和闲置握手。四组同账号实测中，Rust 续轮首字中位数 2.79 秒，Go 2.13 秒。Rust 本地及测量客户端合计约 1.14 毫秒。主要等待发生在上游写完到正文到达之间。下表保留 2.0.0 的三端对照。

## Go、Rust 和原生 Codex · 2.0.0

Windows x64，同账号、GPT-6.3 Astra、max 推理、默认额度。每端 3 组相同合成任务，耗时取中位数。

| 指标 | Go wb8 | Rust 2.0.0 | 原生 Codex CLI 0.177.4 |
|---|---:|---:|---:|
| 首轮正文首字 | 3.51 s | **2.30 s** | 2.97 s |
| 同会话续轮首字 | **2.25 s** | 2.55 s | 3.93 s |
| 首份完整工具参数 | 3.57 s | **2.74 s** | 3.06 s |
| 末个工具调用到回答完成 | 3.06 s | 3.84 s | **1.82 s** |
| 双工具任务全程 | 6.63 s | 6.59 s | **5.15 s** |
| 采样工作集峰值 | 78.18 MiB | **16.14 MiB** | 166.47 MiB |
| 9 个任务累计 CPU 时间 | 78.1 ms | **46.9 ms** | 281.3 ms |
| 正确任务 | 9/9 | 9/9 | 9/9 |

Rust 的首字和首工具分别比 Go 快 34% 和 23%。双工具全程只相差 40 毫秒。续轮和工具后段仍慢于 Go。与原生相比，三组工具后段合计多用 4.97 秒，其中上游报告的总时长相差 4.86 秒。原生另带运行环境和工具定义，三组样本不足以预测长期表现。

[报告与图表](BENCHMARKS_CN.md) · [27 条测量](bench/results/go-rust-codex.csv) · [工具回传计时](bench/results/tool-handoff.csv)

## 使用

安装 [Windows x64 正式版](https://github.com/Kamisamakk/CLIProxyAPI/releases/latest) 或按下方命令构建。默认模式需要本机客户端密钥和有效的 Codex 登录。授权过期后用原登录工具手动续期。仅接入其他服务时可关闭 Codex，详见[配置示例](examples/providers.example.yaml)。

```powershell
cargo test --release --locked
cargo build --release --locked
.\target\release\workbuddy-rs.exe
```

WorkBuddy 的接口地址为 `http://127.0.0.1:8318/v1/chat/completions`。接入工具时保持会话标识稳定，同一逻辑提交重试时沿用幂等键。工具批次通过终态校验并提交收据后才交付，防重窗口为 15 分钟。外部写操作仍需业务端保证幂等。

## 源码

[入口](src/main.rs) · [模型目录](src/catalog.rs) · [调度](src/engine/) · [供应商适配](src/providers/) · [统一事件](src/core.rs) · [响应编码](src/api/render.rs) · [会话与防重](src/state/)

[bench](bench/) 的 Python 程序只用于测量和回归，服务构建和运行只需 Rust 工具链及平台依赖。[Go wb8 分支](https://github.com/Kamisamakk/CLIProxyAPI/tree/codex/workbuddy-next) · [MIT 许可证](LICENSE)
