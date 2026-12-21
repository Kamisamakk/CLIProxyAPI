# WorkBuddy Rust Bridge

**2.0.5** · [首轮实测](FIRST_TURN_CN.md) · [续轮首字分段报告](FOLLOWUP_CN.md) · [Windows x64 下载](https://github.com/Kamisamakk/CLIProxyAPI/releases/latest) · [使用说明](USAGE_CN.md) · [供应商配置](PROVIDERS_CN.md) · [架构图](ARCHITECTURE_CN.md) · [三端报告](NETWORK_CN.md) · [English](README.md)

一个 Rust 进程在 `127.0.0.1:8318` 为 WorkBuddy 提供 Chat Completions 接口。默认直连 Codex，保留 WebSocket 长连接、上下文增量和工具续接。可按模型名显式接入其他 OpenAI 兼容服务。WorkBuddy 负责工具授权和执行。

## 取消后的会话恢复 · 2.0.5

取消推理后，历史里可能留下无正文、无工具调用的助手占位消息。Codex 路由会在已有后续用户消息时跳过该占位，保留实际正文、工具调用和工具结果的顺序。若请求校验仍失败，本地日志会显示固定的拒绝原因和条目数量。

## WorkBuddy 兼容性 · 2.0.4

Codex 路由接受 WorkBuddy 的消息追踪信息和文本块显示注释。仅变动这些字段时，历史校验与工具防重结果保持一致。工具列表缺失或为空时，显式 `reasoning_effort=none` 转为 `low`。其他推理档位及默认服务层级保持不变。

[消息兼容和断线排查](USAGE_CN.md#消息兼容和断线排查) · [本地回归](bench/guard_local.py)

## 首轮生成 · 2.0.3

同账号、同代理、GPT-6.3 Astra、max 推理、默认额度。两组配对的首字中位数如下。原生线程准备单独计时。两端系统指令正文和任务历史相同，原生另带内建工具与环境。

| 场景 | Rust 2.0.3 | 原生 Codex CLI 0.177.4 |
|---|---:|---:|
| 客户端未注册工具 | 3.850 s | 3.091 s |
| 客户端注册同一个查表工具 | 2.636 s | 2.270 s |

没有观察到稳定的 2.5 秒本地等待。修复等价默认参数意外中断上下文续接的问题。回环验证中，首轮显式 auto、下一轮省略时，续轮 JSON 从 53,734 降到 874 字节。没有增加生产预热调用或虚构工具。

[请求对照和单变量实验](FIRST_TURN_CN.md) · [43 次实验](bench/results/v2.0.3/ablation.csv) · [10 次验收](bench/results/v2.0.3/acceptance.csv)

## Go、Rust 和原生 Codex · 2.0.2

同一有效账号、GPT-6.3 Astra、max 推理、默认档位，四组配对任务通过同一个本机代理。时间为中位数，原生线程准备时间另列。首批回包表示同一隧道内首次收到下行数据。

| 指标 | Go wb8 | Rust 2.0.2 | 原生 Codex 0.177.4 |
|---|---:|---:|---:|
| 首轮首字 | 5.733 s | 4.787 s | **2.288 s** |
| 续轮提交后首批回包 | 496 ms | **349 ms** | 374 ms |
| 续轮首字 | **2.186 s** | 2.209 s | 2.272 s |
| 续轮服务端整轮 | 1.917 s | **1.890 s** | 1.903 s |
| 采样工作集峰值 | 53.37 MiB | **14.94 MiB** | 129.75 MiB |
| 8 次请求累计 CPU | 109.4 ms | **62.5 ms** | 328.1 ms |
| 正确请求 | 8/8 | 8/8 | 8/8 |

Rust 续轮首字与 Go 相差 23 毫秒。首轮仍比原生慢约 2.50 秒。压缩减少上传字节，也会增加 CPU 消耗。逻辑输入相同，原生另带工具与环境信息。四组样本不能预测长期表现。

[代理、TLS 与首帧分解](NETWORK_CN.md) · [逐次记录](bench/results/v2.0.2/proxy.csv) · [历史双工具对照](BENCHMARKS_CN.md)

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
