# WorkBuddy Rust Bridge

**1.1.0** · [Windows x64](https://github.com/Kamisamakk/CLIProxyAPI/releases/latest) · [安装与配置](USAGE_CN.md) · [三端对比报告](BENCHMARKS_CN.md) · [English](README.md)

面向 WorkBuddy 的独立 Rust 服务。进程监听 `127.0.0.1:8318`，直接连接 Codex 上游，按调用方、对话和子代理隔离连接。工具授权与执行由 WorkBuddy 完成。

## Go、Rust 和原生 Codex 对比

Windows x64 · GPT-6.3 Astra · max 推理 · 默认额度。每端 6 组、18 个任务，耗时取中位数。

| 指标 | Go wb8 | Rust 1.1.0 | 原生 Codex CLI 0.177.4 |
|---|---:|---:|---:|
| 首轮正文首字 | 5.60 s | 3.86 s | **2.79 s** |
| 同会话续轮首字 | 2.22 s | 2.69 s | **2.14 s** |
| 首份完整工具参数 | 3.99 s | **2.64 s** | 2.85 s |
| 末个工具调用到回答完成 | 2.29 s | 2.20 s | **2.01 s** |
| 双工具任务全程 | 7.52 s | 5.08 s | **4.99 s** |
| 采样工作集峰值 | 80.35 MiB | **15.98 MiB** | 169.36 MiB |
| 正确任务 | 18/18 | 18/18 | 18/18 |

这轮 Rust 比 Go 的首轮首字快 31%，双工具全程缩短 32%。**续轮首字仍比 Go 慢 0.47 秒**。内存统计覆盖桥接进程或原生专用进程树。三端使用同一账号和应用输入，桥接对照构建临时适配了登录读取，原生会附加运行环境与内置工具。

[查看逐组数据、计时边界和限制](BENCHMARKS_CN.md) · [54 条测量记录](bench/results/go-rust-codex.csv)

## 从源码运行

只需 Rust 工具链和平台链接器。先准备本机配置与有效 Codex 登录，在仓库根目录执行以下命令。

```powershell
cargo test --release --locked
cargo build --release --locked
.\target\release\workbuddy-rs.exe
```

WorkBuddy 的 GPT 模型接口使用 `http://127.0.0.1:8318/v1/chat/completions`，密钥沿用本机客户端密钥。登录到期需手动续期。

## 核心代码

| 文件 | 职责 |
|---|---|
| [src/main.rs](src/main.rs) | Axum 入口、请求调度和流式交付 |
| [src/protocol.rs](src/protocol.rs) | 请求转换、历史校验和工具结果排序 |
| [src/transport.rs](src/transport.rs) | 直连 Codex、WebSocket 复用和 HTTP 后备 |
| [src/events.rs](src/events.rs) | 校验事件顺序、调用 ID 和终态 |
| [src/state.rs](src/state.rs) | 会话隔离、工具防重和持久化收据 |
| [src/config.rs](src/config.rs) · [src/metrics.rs](src/metrics.rs) | 配置、登录读取和本机性能统计 |

[bench](bench/) 的 Python 代码只用于测试。Go 实现保留在 [Go wb8 分支](https://github.com/Kamisamakk/CLIProxyAPI/tree/codex/workbuddy-next)，Rust 不依赖 Go 进程或编译器。

[MIT 许可证](LICENSE)
