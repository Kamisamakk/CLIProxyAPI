# WorkBuddy Rust 桥接 1.0.0

[性能与稳定性对比报告](BENCHMARKS_CN.md) · [同账号逐次数据](bench/results/tool-return.csv) · [服务端计时明细](bench/results/upstream-timing.csv)

首个正式版本，默认只监听 `127.0.0.1:8318`。本程序直接连接 Codex，日常运行无需同时启动 Go 服务。[Go 稳定版](https://github.com/Kamisamakk/CLIProxyAPI/tree/codex/workbuddy-next) 保留作兼容和回退。以下构建命令在 `workbuddy-rs` 目录执行。

## 快速启动

Windows x64 可下载[正式版压缩包](https://github.com/Kamisamakk/CLIProxyAPI/releases/latest)，核对 SHA-256 后解压。启动前准备本机 CLIProxyAPI 格式的配置和已获授权的 Codex 登录文件。双击 `workbuddy-rs.exe` 或在 PowerShell 运行它，保持进程运行即可。发行包不包含账号、密钥、认证文件或会话数据库。

如果沿用已有的 WorkBuddy 配置，只把需要桥接的 GPT 模型地址改为 `http://127.0.0.1:8318/v1/chat/completions`，保留本机客户端密钥。工具尚在执行时不要切换入口。程序不会自动接管 Grok 等其他供应商，也不会刷新 OAuth 登录。到期后请用原认证工具手动续期，并确认授权目录内的登录文件已更新。

## 从源码构建

安装 Rust stable 和 Windows MSVC C++ 构建工具后运行以下命令。

```powershell
cargo test --release --locked
cargo clippy --release --locked --all-targets -- -D warnings
cargo build --release --locked
.\target\release\workbuddy-rs.exe
```

OpenAI SDK 的 base URL 取 `http://127.0.0.1:8318/v1`。先通过 [健康检查](http://127.0.0.1:8318/healthz) 确认版本和默认服务档位。

| 选项 | 行为 |
|---|---|
| WB_RS_PORT | 默认 8318，拒绝 8317 和 0。仅 IPv4 回环 |
| WB_RS_CONFIG | 默认读取用户目录下 `.cli-proxy-api/config.yaml`。支持现有扁平配置的 api-keys、auth-dir、proxy-url |
| WB_RS_STATE | 默认用户目录下 `.workbuddy-rs`，存放独立的 delivery.redb |
| WB_RS_KEY | 可选。进程内单独的本机客户端密钥，覆盖配置文件里的客户端密钥 |
| WB_RS_PRECONNECT | 默认为 1，设为 0 可关闭提前握手。两种模式都允许同会话安全续接 |
| WB_RS_UPLOAD_MS | 入队取得执行权后本机接收正文的时限。默认 30000 毫秒，支持 100 至 300000 毫秒，不影响模型生成时间 |
| WB_RS_TOOL_PROTOCOL | 默认 typed。batch 为旧版字符串结果。compact 为仅接受 JSON 的自定义工具实验模式 |
| WB_RS_MOCK_WS | 仅测试编译允许，限 127.0.0.1，与正式凭据路径隔离 |

登录由现有认证工具维护。程序只读启用的 `codex-*.json` 文件，每轮重新检查令牌版本与本地选择顺序，既不写入也不刷新授权文件。支持直连或本机 HTTP CONNECT 出站代理。不将入站 Authorization 转发到模型端。客户端密钥、端口和代理配置更改后要重启 Rust 服务。不会修改 WorkBuddy 默认模型或其他服务的配置。

## 设计

- 本机接收正文前先预留容量，分块上传随数据逐步预留。单请求上限 32 MiB，共用 128 MiB 原始正文预算，进程实际内存还包含解析、上下文与连接。超大、超时或容量不足分别返回 413、408、429。大请求的 JSON 解析和历史计算让出异步工作线程。
- 接管上一轮连接前先验证工具结果。缺失或重复 ID 的批次不会破坏原父响应。只在计算摘要时忽略解析无歧义的 JSON 参数排版和对象键序差异。字符串内空白、数组顺序、函数参数值和工具定义的实质变化仍参与检查。原始出站值不改写。
- 空闲连接只有一个读取者，被动回应上游 Ping，不主动创建模型请求。断开或收到残留业务帧后弃用该连接。接管预连接与必要的冷拨共用 25 秒握手预算。明确返回 401 的令牌版本在接下来 60 秒排到其他版本之后，刷新后的令牌立即按原优先级参与选择。
- 已鉴权客户端可用 `GET /v1/bridge/stats` 查看每个本机密钥最近 256 次已完成的工具回传。返回增量命中、超过 5 秒次数、排队、入口到提交、服务端与总耗时分布。P50 和 P95 使用向上取整的顺位，缺失服务端时长的样本不计入该项。各项不能简单相加。只在内存保留数值和标志，进程退出即清空。

- 使用 Axum、Tokio 和单一 Responses WebSocket 读取路径。借鉴 [cliproxy-rs 中的连接归属与生命周期](https://github.com/vayungodara/cliproxy-rs/blob/986e1433f3cf12007a9f6c91ec509f02942e30e4/crates/cpa-exec/src/codex_ws.rs)，每个调用方、对话和子代理有独立 FIFO。请求头通过鉴权后先入队，再接收和解析正文。上游身份或模型变化即撤销旧连接。最多保留 32 个会话，每个会话最多 8 个等待请求，空闲 150 秒后失效。
- 启动、已鉴权的模型列表查询和正常 WebSocket 提交可触发一次预连接。最多储备 1 条未使用的连接，按登录文件和令牌版本隔离。握手不带会话头，不发模型请求，不定时补仓。首次使用才随请求写入 prompt_cache_key。取走的连接永远不回公共槽位。超过 55 秒、上游关闭或带残留业务帧的预连接会被弃用。刚启动、长时间闲置或多会话同时首发仍可能等待建连。
- 借鉴 [Codex 客户端的增量请求](https://github.com/openai/codex/blob/rust-v0.177.4/codex-rs/core/src/client.rs)，核对历史摘要、上一轮可见输出、工具和请求参数后，才在原连接上复用 previous_response_id。编辑消息、变更工具、断线或无法证明连续时发送完整历史。仅在上游明确拒绝关联的旧响应且无输出时，允许一次完整重建。
- WorkBuddy 继续使用 Chat Completions，支持文本流、非流式回复、图片输入、工具与推理摘要。支持的 Astra 函数组合使用 [Responses Lite](https://github.com/openai/codex/blob/rust-v0.177.4/codex-rs/core/tests/suite/responses_lite.rs) 的 additional_tools，声明一次 JSON 批次。只接收名单内的函数，成批校验后按调用 ID 交付，结果可逆序返回。授权、业务参数校验和执行仍在 WorkBuddy。程序不执行模型给出的程序代码。
- 默认 typed 模式用 `function_call_output` 的 `input_text` 块承载有序 JSON 数组。单个文本块和普通字符串均可增量回传。多模态输出、父响应丢失或历史改写后，完整重建时保留真实函数声明，并按原始调用顺序复位结果，不编造旧外层 ID。实验模式 compact 使用 functions 命名空间下的 wb_calls，输入只接受 JSON 二元组数组。它没有运行 JavaScript 的能力。
- typed 模式的会话和轮次标识来自桥接自身，同一工具链沿用同一轮次，用户开始下个回合才换新轮次。保留 max 等调用方指定的推理档位、auto 摘要和 Lite 的 all_turns。增量请求只发送结果和父响应关联，不手动拼接摘要或重复回传加密推理。客户端流式显示、摘要和同批结果回传顺序的变化不再使合法父响应失效。
- 参考 [Codex 的 WS 路由](https://github.com/openai/codex/blob/rust-v0.177.4/codex-rs/core/src/client.rs#L1595-L1611)，握手携带当前模型及默认服务层级的 `x-codex-routing-hint`。空闲预连接按模型和凭据版本分配。只有上游握手或明确的 response.metadata 可以提供 `x-codex-turn-state`。它仅在内存中保留，只有同一条连接上经校验的工具续接可沿用。新用户轮次、重建、取消、身份变化和断线都不继承。Rust 不在后台发送额外模型请求。
- 推荐每次逻辑提交使用唯一的 `Idempotency-Key`，原样重试时沿用它。回传工具结果是新提交，应换新键。也支持按顺序选用 `X-Conversation-Message-Id`、`X-Conversation-Request-Id`、`X-Request-Id`。这三种标识与消息历史摘要共同防重。只有相邻的同批结果按调用 ID 规范化。忽略未上送的助手推理摘要、JSON 外层排版和对象键序，保留参数数组顺序、正文与结果内容。升级后仍检查旧版相同请求的收据。
- 在途重复与已交付重复分别返回 409 和错误码 `request_in_flight` 或 `tool_already_released`。工具批次通过终态校验并持久化 15 分钟摘要标记后才下发。重复请求不会清除原会话的父响应。交付状态不明时不自动重放。无稳定标识、换端口或超过防重窗口的重试没有此保障。桥接保护的是工具交付，外部系统仍需自行保证写操作幂等。
- 日志区分 `dial=ready`（提前完成握手）、`joining`（等待同一次握手）、`cold`（现场建连）、`session`（同一会话）和 `fallback`（HTTP）。`handshake_ms` 包含隧道和握手，`wait_ms` 仅统计当前请求等连接的耗时。`release_us` 记录终态交付校验后的本机处理时间，工具批次包含收据提交。
- 每个已验证的 WS 终态附一行 `timing`。时间从提交后开始，用单调时钟记录第一帧、response.created、首个正文、计时帧和终态。按[原生客户端的计时事件](https://github.com/openai/codex/blob/rust-v0.177.4/codex-rs/codex-api/src/endpoint/responses_websocket.rs#L1320-L1347)只提取白名单数值，未返回的字段保持缺失。计时不参与业务顺序判断，不等待额外帧。日志不写入服务端状态内容、鉴权头、提示、回复或工具参数。
- 只支持现有 WorkBuddy 使用的 GPT 子集。服务层级固定 default，拒绝加速档和未实现的请求字段。授权之外不导入完整 Go 配置。没有多厂商路由、管理面板、自动登录、全量正文日志或 WebSocket 消息压缩。模型列表为本地支持列表，不代表账号一定有权使用每一项。

## 可复现实验

真实调用会消耗正常使用额度。准备仅在当前进程内生效的 `WB_BENCH_KEY`，另可为隔离 Go 对照提供 `WB_BENCH_GO_KEY`。进入仓库根目录后执行。端口和进程号必须对应实际实例。

```powershell
python -B workbuddy-rs/bench/bench_three.py --self-test
python -B workbuddy-rs/bench/bench_three.py --rust-only --tools-only --native-timing --alternate-format --rust-pid <Rust进程号> --rust-port 8318 --control-pid <对照进程号> --control-port 8319 --seed 26122191 --groups 6 --rows 1800 --sample-ms 40
python -B workbuddy-rs/bench/bench_three.py --rust-only --tools-only --native-timing --rust-pid <Rust进程号> --rust-port 8318 --control-pid <对照进程号> --control-port 8319 --seed 26122161 --groups 6 --rows 1800 --sample-ms 40
python -B workbuddy-rs/bench/bench_three.py --rust-only --tools-only --rust-pid <Rust进程号> --rust-port 8318 --control-pid <旧版Rust进程号> --control-port 8319 --seed 26122107 --groups 6 --rows 1800 --sample-ms 40
python -B workbuddy-rs/bench/bench_three.py --rust-only --tools-only --typed-return --rust-pid <Rust进程号> --rust-port 8318 --control-pid <旧版Rust进程号> --control-port 8319 --seed 26122127 --groups 3 --rows 1800 --sample-ms 40
python -B workbuddy-rs/bench/bench_three.py --rust-only --rust-pid <Rust进程号> --rust-port 8318 --seed 26122091 --groups 4 --rows 1800 --sample-ms 40
python -B workbuddy-rs/bench/bench_three.py --rust-pid <Rust进程号> --go-pid <Go进程号> --rust-port 8318 --go-port 8319 --seed 26122082 --groups 3 --rows 1800 --sample-ms 40
```

每组轮换首发顺序。文本两轮和双工具任务分别创建新会话。应用层历史指纹用于检查三端是否一致。原生 app-server 有额外工具及环境数据，因此还要对照 input_tokens。Windows Job Object 测试原生专用进程树，桥接只计指定 PID。CPU 时间存在系统粒度，短请求读数为 0 不能解读为没有 CPU 成本。

`after_tools_ms` 是最后一份工具参数到最终回复结束的耗时。`handoff_to_text_ms` 从客户端开始回传结果到正文首字计时。原生从最后一次动态工具 RPC 回应写出后计，桥接从发出结果 HTTP 请求前计。两者包含客户端与网络等待，不能解释成纯推理时间。`final_usage` 单列最后一轮的输入、缓存、输出与推理 token。

使用 `--native-timing` 时，只有此次创建的 app-server 启用计时诊断。在内存中按线程和轮次关联，退出后输出匿名的 `native_timing` 及缺失或歧义计数。第二个测试块可使用 `--reverse-order --seed 26122173` 反转顺序。原生预热另计，取 scope=turn、timing_index=2 的 server_timing_total_ms 与第二次提交比较。不要把累计的 num_engine_calls 或 num_sampled_tokens_total 逐帧相加，也不要将第一帧的 server_timing_total_ms 从第二帧减去。服务端总时长与客户端计时的差包含网络和测量边界，client_tool_pause_total_ms 也包含客户端往返，不能作为独立耗时再相加。

离线测试需要 Python 3.10+、websockets 14+、Go 1.26、已缓存的 Go 模块和本地 Codex CLI。请使用单独的 mock 输出目录，避免覆盖正式二进制。测试从仓库根目录执行。

```powershell
cargo build --manifest-path workbuddy-rs/Cargo.toml --release --locked --features mock --target-dir workbuddy-rs/target/mock
python -B workbuddy-rs/bench/trace_tools.py --rust-mock workbuddy-rs/target/mock/release/workbuddy-rs.exe --rows 1800
python -B workbuddy-rs/bench/trace_tools.py --rust-mock workbuddy-rs/target/mock/release/workbuddy-rs.exe --rows 1800 --typed-return --rust-only
python -B workbuddy-rs/bench/guard_local.py --rust-mock workbuddy-rs/target/mock/release/workbuddy-rs.exe --expiry --reaper --dial --routing --idle --admission
python -B workbuddy-rs/bench/recover_local.py --rust-mock workbuddy-rs/target/mock/release/workbuddy-rs.exe
python -B workbuddy-rs/bench/soak_local.py --rust-mock workbuddy-rs/target/mock/release/workbuddy-rs.exe --seconds 600 --sessions 12 --report-seconds 20
python -B workbuddy-rs/bench/stress_local.py --rust-mock workbuddy-rs/target/mock/release/workbuddy-rs.exe --sessions 4 --turns 10
python -B workbuddy-rs/bench/stress_local.py --rust-mock workbuddy-rs/target/mock/release/workbuddy-rs.exe --sessions 4 --turns 10 --payload-kib 1024
```

`--alternate-format` 只在偶数组把历史工具参数重新缩进并按键名序列化工具定义，结果始终是原始字符串。另一个选项 `--typed-return` 把每个字符串装进单个文本块，再按逆序回传。原生动态工具通过 app-server 回传相同文本值。请分别统计不同场景。

Go 的模拟路径通过测试夹具调用真实 WebSocket 执行器，跳过正式鉴权与 HTTP 路由。原生使用隔离无登录的本机模型提供方，故障注入没有覆盖其真实 HTTP 后备。生产版不会加载模拟上游。

`trace_tools.py` 在无账号的本机模拟上游接收两次真实出站帧，只输出字段形态和合成查表校验。模拟环境包含的模型目录和内置工具可能与真实服务不同。`guard_local.py` 覆盖慢上传、取消、匿名并发提交、重启防重、过期或污染连接淘汰，以及工具交付后重试跨越清理周期。`soak_local.py` 每 3 个子代理共享一个对话标识。用 `--reorder-every 2` 对每隔一批执行第二次工具交付，并用换序的第一批结果重试。伪上游检查每条连接的归属、每轮的父响应和每个工具结果的位置。客户端把无副作用的查表计数作为模拟执行，分别统计重复上游提交和重复工具交付。只有最后一行 `summary` 为 `pass` 才表示整轮通过。
