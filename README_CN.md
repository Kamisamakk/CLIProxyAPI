# WorkBuddy Rust Bridge

**1.2.0** · [Windows x64](https://github.com/Kamisamakk/CLIProxyAPI/releases/latest) · [安装配置](USAGE_CN.md) · [单进程架构](ARCHITECTURE_CN.md) · [实测报告](BENCHMARKS_CN.md) · [English](README.md)

一个 Rust 进程为 WorkBuddy 提供本机 GPT 接口，默认监听 `127.0.0.1:8318`。桥接直接连接 Codex 上游。WorkBuddy 负责工具授权和实际执行。

## Go、Rust 和原生 Codex

Windows x64，GPT-6.3 Astra，max 推理，默认额度。同一账号每端 3 组，每组含首轮、续轮和双工具任务。时间取中位数。

| 指标 | Go wb8 | Rust 1.2.0 | 原生 Codex CLI 0.177.4 |
|---|---:|---:|---:|
| 首轮正文首字 | 6.34 s | 4.55 s | **2.54 s** |
| 同会话续轮首字 | 2.09 s | **1.99 s** | 2.33 s |
| 首份完整工具参数 | 3.99 s | **2.55 s** | 2.86 s |
| 末个工具调用到回答完成 | 2.06 s | 2.10 s | **1.72 s** |
| 双工具任务全程 | 8.04 s | **5.16 s** | 5.71 s |
| 采样工作集峰值 | 75.79 MiB | **13.86 MiB** | 178.36 MiB |
| 正确任务 | 9/9 | 9/9 | 9/9 |

Rust 在首轮首字和首工具两项中三组均快于 Go。工具回传后段的中位数仍比 Go 慢约 46 毫秒。样本较小，受网络和上游生成影响。原生为独立 app-server 进程树，包含额外环境信息。

[完整报告与图表](BENCHMARKS_CN.md) · [27 条逐次数据](bench/results/go-rust-codex.csv) · [本机性能对照](ARCHITECTURE_CN.md#本机对照)

## 从源码构建

准备 Rust stable、平台链接器、本机配置和有效 Codex 登录文件，在仓库根目录执行。

```powershell
cargo test --release --locked
cargo build --release --locked
.\target\release\workbuddy-rs.exe
```

将 WorkBuddy 的 GPT 模型接口设为 `http://127.0.0.1:8318/v1/chat/completions`，沿用本机客户端密钥。登录到期需手动续期。

## 核心模块

[main](src/main.rs) 与 [app](src/app.rs) 组装服务。[api](src/api/) 接受请求，[engine](src/engine/) 调度工作，[protocol](src/protocol/) 生成增量或完整请求，[transport](src/transport/) 直连上游，[events](src/events/) 检查响应顺序和批次，[state](src/state/) 管理会话与防重收据。详见[数据流和模块边界](ARCHITECTURE_CN.md)。

[bench](bench/) 下的 Python 程序只用于测试。构建和运行服务不依赖 Python 或 Go。[Go wb8 兼容分支](https://github.com/Kamisamakk/CLIProxyAPI/tree/codex/workbuddy-next) · [MIT 许可证](LICENSE)
