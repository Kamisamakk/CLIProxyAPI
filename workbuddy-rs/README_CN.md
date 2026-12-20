# WorkBuddy Rust 桥接

独立分支实验程序，默认只监听 `127.0.0.1:8318`。Go 稳定版在 8317 继续运行。本程序直接连接 Codex，不向 Go 版转发推理请求。根目录的 Go 服务代码保留，以下命令在 `workbuddy-rs` 目录执行。

## 快速启动

安装 Rust stable 和 Windows MSVC C++ 构建工具后运行以下命令。

```powershell
cargo test --release --locked
cargo clippy --release --locked --all-targets -- -D warnings
cargo build --release --locked
.\target\release\workbuddy-rs.exe
```

将 WorkBuddy 单独的自定义模型连接指向 [本机 Chat Completions 端点](http://127.0.0.1:8318/v1/chat/completions)，沿用已配置的本机客户端密钥。OpenAI SDK 的 base URL 取 `http://127.0.0.1:8318/v1`。先通过 [健康检查](http://127.0.0.1:8318/healthz) 确认进程。不要在有未确认工具副作用的会话中途切换端口；两个进程的防重库不共享。

| 选项 | 行为 |
|---|---|
| WB_RS_PORT | 默认 8318，拒绝 8317 和 0。仅 IPv4 回环 |
| WB_RS_CONFIG | 默认读取用户目录下 `.cli-proxy-api/config.yaml`。支持现有扁平配置的 api-keys、auth-dir、proxy-url |
| WB_RS_STATE | 默认用户目录下 `.workbuddy-rs`，存放独立的 delivery.redb |
| WB_RS_KEY | 可选。进程内单独的本机客户端密钥，覆盖配置文件里的客户端密钥 |
| WB_RS_MOCK_WS | 仅测试编译允许，限 127.0.0.1，与正式凭据路径隔离 |

登录由现有认证工具维护。程序只读启用的 `codex-*.json` 文件，每轮重新检查令牌版本与本地选择顺序，既不写入也不刷新授权文件。支持直连或本机 HTTP CONNECT 出站代理。不将入站 Authorization 转发到模型端。客户端密钥、端口和代理配置更改后要重启 Rust 服务。不会修改 WorkBuddy 默认模型或其他服务的配置。

## 设计

- 使用 Axum、Tokio 和单一 Responses WebSocket 读取路径。借鉴 [cliproxy-rs 中的连接归属与生命周期](https://github.com/vayungodara/cliproxy-rs/blob/986e1433f3cf12007a9f6c91ec509f02942e30e4/crates/cpa-exec/src/codex_ws.rs)，每个调用方、对话和子代理有独立 FIFO。上游身份或模型变化即撤销旧连接。最多保留 32 个会话，每个会话最多 8 个等待请求，空闲 150 秒后失效。没有后台推理保活。
- 借鉴 [Codex 客户端的增量请求](https://github.com/openai/codex/blob/rust-v0.177.4/codex-rs/core/src/client.rs)，核对历史摘要、上一轮可见输出、工具和请求参数后，才在原连接上复用 previous_response_id。编辑消息、变更工具、断线或无法证明连续时发送完整历史。仅在上游明确拒绝关联的旧响应且无输出时，允许一次完整重建。
- WorkBuddy 继续使用 Chat Completions，支持文本流、非流式回复、图片输入、工具与推理摘要。支持的 Astra 函数组合使用 [Responses Lite](https://github.com/openai/codex/blob/rust-v0.177.4/codex-rs/core/tests/suite/responses_lite.rs) 的 additional_tools，声明一次 JSON 批次。只接收名单内的函数，成批校验后按调用 ID 交付，结果可逆序返回。授权、业务参数校验和执行仍在 WorkBuddy。程序不执行模型给出的程序代码。
- 客户端可用 `Idempotency-Key`，或提供稳定的 `X-Conversation-Id` 加消息或请求 ID。发出工具前先写入 15 分钟的摘要标记。明确重复返回 409。交付状态不明时不自动重放。无稳定请求标识时无法提供重复请求防护，客户端仍需核查带有副作用的操作。
- 只支持现有 WorkBuddy 使用的 GPT 子集。服务层级固定 default，拒绝加速档和未实现的请求字段。授权之外不导入完整 Go 配置。没有多厂商路由、管理面板、自动登录、全量正文日志或 WebSocket 消息压缩。模型列表为本地支持列表，不代表账号一定有权使用每一项。

## 可复现实验

真实调用会消耗正常使用额度。准备仅在当前进程内生效的 `WB_BENCH_KEY`，另可为隔离 Go 对照提供 `WB_BENCH_GO_KEY`。进入仓库根目录后执行。端口和进程号必须对应实际实例。

```powershell
python -B workbuddy-rs/bench/bench_three.py --self-test
python -B workbuddy-rs/bench/bench_three.py --rust-pid <Rust进程号> --go-pid <Go进程号> --rust-port 8318 --go-port 8319 --seed 26122082 --groups 3 --rows 1800 --sample-ms 40
```

每组轮换首发顺序。文本两轮和双工具任务分别创建新会话。应用层历史指纹用于检查三端是否一致。原生 app-server 有额外工具及环境数据，因此还要对照 input_tokens。Windows Job Object 测试原生专用进程树；桥接只计指定 PID。CPU 时间存在系统粒度，短请求读数为 0 不能解读为没有 CPU 成本。

离线测试需要 Python 3.10+、websockets 14+、Go 1.26、已缓存的 Go 模块和本地 Codex CLI。请使用单独的 mock 输出目录，避免覆盖正式二进制。测试从仓库根目录执行。

```powershell
cargo build --manifest-path workbuddy-rs/Cargo.toml --release --locked --features mock --target-dir workbuddy-rs/target/mock
python -B workbuddy-rs/bench/stress_local.py --rust-mock workbuddy-rs/target/mock/release/workbuddy-rs.exe --sessions 4 --turns 10
python -B workbuddy-rs/bench/stress_local.py --rust-mock workbuddy-rs/target/mock/release/workbuddy-rs.exe --sessions 4 --turns 10 --payload-kib 1024
```

Go 的模拟路径通过测试夹具调用真实 WebSocket 执行器，跳过正式鉴权与 HTTP 路由。原生使用隔离无登录的本机模型提供方，故障注入没有覆盖其真实 HTTP 后备。生产版不会加载模拟上游。
