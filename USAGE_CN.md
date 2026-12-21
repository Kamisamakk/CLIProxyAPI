# WorkBuddy Rust Bridge 使用说明

[首页](README_CN.md) · [三端对比报告](BENCHMARKS_CN.md) · [正式版](https://github.com/Kamisamakk/CLIProxyAPI/releases/latest)

[单进程架构](ARCHITECTURE_CN.md) · [本地调度与资源测量](bench/bench_local.py)

## 快速启动

2.0.5 默认启用 Codex，可通过[供应商配置](PROVIDERS_CN.md)添加 OpenAI 兼容 Chat 服务或仅启用 Chat。以下默认启动方式沿用 Codex 登录。

Windows x64 可下载[正式版压缩包](https://github.com/Kamisamakk/CLIProxyAPI/releases/latest)，核对 SHA-256 后解压。启动前准备本机 CLIProxyAPI 格式的配置和已获授权的 Codex 登录文件。双击 `workbuddy-rs.exe` 或在 PowerShell 运行它，保持进程运行即可。发行包不包含账号、密钥、认证文件或会话数据库。

如果沿用已有的 WorkBuddy 配置，只把需要桥接的 GPT 模型地址改为 `http://127.0.0.1:8318/v1/chat/completions`，保留本机客户端密钥。工具尚在执行时不要切换入口。程序不会自动接管 Grok 等其他供应商，也不会刷新 OAuth 登录。到期后请用原认证工具手动续期，并确认授权目录内的登录文件已更新。

## 从源码构建

安装 Rust 1.95 或更高版本、Git 和 Windows MSVC C++ 构建工具，在仓库根目录运行。服务的构建和运行都不需要 Go 或 Python。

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
| WB_RS_PROVIDERS | 可选的供应商 YAML 文件路径。未指定时仅启用 Codex |
| WB_RS_DRAIN_FILE | 可选的排空标记文件绝对路径，详见[维护时排空](PROVIDERS_CN.md#维护时排空) |
| WB_RS_WS_DEFLATE | 默认 1，协商 WebSocket 压缩。设为 0 可关闭，重启生效 |
| WB_RS_PRECONNECT | 默认为 1，设为 0 可关闭提前握手。两种模式都允许同会话安全续接 |
| WB_RS_UPLOAD_MS | 入队取得执行权后本机接收正文的时限。默认 30000 毫秒，支持 100 至 300000 毫秒，不影响模型生成时间 |
| WB_RS_TOOL_PROTOCOL | 默认 batch。typed 使用文本块，compact 为只接收 JSON 的实验模式 |
| WB_RS_MOCK_WS | 仅测试编译允许，限 127.0.0.1，与正式凭据路径隔离 |

登录由现有认证工具维护。程序只读启用的 `codex-*.json` 文件，每轮重新检查令牌版本与本地选择顺序，既不写入也不刷新授权文件。支持直连或本机 HTTP CONNECT 出站代理。不将入站 Authorization 转发到模型端。客户端密钥、端口和代理配置更改后要重启 Rust 服务。不会修改 WorkBuddy 默认模型或其他服务的配置。

## 请求路径

建议在每轮保持相同的 `X-Conversation-Id`、`X-Session-Id` 和 `X-Agent-Id`。至少提供对话或会话标识才能跨轮复用连接。允许发起工具调用时，如果没有请求标识，持久会话会使用规范化历史防重。匿名请求同时缺少幂等键和消息或请求标识时，工具请求会返回 400。

### Codex 路由和共用的交付规则

- 在 GPT-6.3 Astra 的无工具纯文本会话中，保留完整的开发者和用户消息，采用 Responses Lite 的 all_turns 推理上下文和 low 文本详细度。不会降低客户端指定的推理档位。后续纯文本增量保留父响应、缓存键和工具策略，每个用户轮次使用独立标识。图像、其他模型和显式禁用工具的请求保留原有路由。
- 对允许并行的普通函数，先校验整批参数再交付。回传结果按调用 ID 配对，恢复到请求顺序后打包。不执行模型给出的脚本，不丢弃工具结果。

- 本机接收正文前先预留容量，分块上传随数据逐步预留。单请求上限 32 MiB，共用 128 MiB 原始正文预算，进程实际内存还包含解析、上下文与连接。超大、超时或容量不足分别返回 413、408、429。大请求的 JSON 解析和历史计算让出异步工作线程。
- 接管上一轮连接前先验证工具结果。缺失或重复 ID 的批次不会破坏原父响应。只在计算摘要时忽略解析无歧义的 JSON 参数排版和对象键序差异。字符串内空白、数组顺序、函数参数值和工具定义的实质变化仍参与检查。原始出站值不改写。
- 空闲连接只有一个读取者，被动回应上游 Ping，不主动创建模型请求。断开或收到残留业务帧后弃用该连接。接管预连接与必要的冷拨共用 25 秒握手预算。明确返回 401 的令牌版本在接下来 60 秒排到其他版本之后，刷新后的令牌立即按原优先级参与选择。
- 已鉴权客户端可用 `GET /v1/bridge/stats` 查看每个本机密钥最近 256 次已完成的工具回传。可查看各供应商分组和当前排空状态。返回增量命中、超过 5 秒次数、排队、入口到提交、服务端与总耗时分布。P50 和 P95 使用向上取整的顺位，缺失服务端时长的样本不计入该项。各项不能简单相加。只在内存保留数值和标志，进程退出即清空。

- 使用 Axum、Tokio 和单一 Responses WebSocket 读取路径。借鉴 [cliproxy-rs 中的连接归属与生命周期](https://github.com/vayungodara/cliproxy-rs/blob/986e1433f3cf12007a9f6c91ec509f02942e30e4/crates/cpa-exec/src/codex_ws.rs)，每个调用方、对话和子代理有独立 FIFO。请求头通过鉴权后先入队，再接收和解析正文。上游身份或模型变化即撤销旧连接。最多保留 32 个会话，每个会话最多 8 个等待请求，空闲 150 秒后失效。
- 启动和新建连接的首次 WebSocket 提交可触发一次预连接。最多储备 1 条未使用的连接，按登录文件和令牌版本隔离。握手不带会话头，不发模型请求，不定时补仓。首次使用才随请求写入 prompt_cache_key。取走的连接永远不回公共槽位。超过 55 秒、上游关闭或带残留业务帧的预连接会被弃用。刚启动、长时间闲置或多会话同时首发仍可能等待建连。
- 借鉴 [Codex 客户端的增量请求](https://github.com/openai/codex/blob/rust-v0.177.4/codex-rs/core/src/client.rs)，核对历史摘要、上一轮可见输出、工具和请求参数后，才在原连接上复用 previous_response_id。编辑消息、变更工具、断线或无法证明连续时发送完整历史。仅在上游明确拒绝关联的旧响应且无输出时，允许一次完整重建。
- WorkBuddy 继续使用 Chat Completions，支持文本流、非流式回复、图片输入、工具与推理摘要。支持的 Astra 函数组合使用 [Responses Lite](https://github.com/openai/codex/blob/rust-v0.177.4/codex-rs/core/tests/suite/responses_lite.rs) 的 additional_tools，声明一次 JSON 批次。只接收名单内的函数，成批校验后按调用 ID 交付，结果可逆序返回。授权、业务参数校验和执行仍在 WorkBuddy。程序不执行模型给出的程序代码。
- 默认 batch 用有序 JSON 数组字符串回传工具结果，typed 改用 `input_text` 内容块。单个文本块和普通字符串均可增量回传。多模态输出、父响应丢失或历史改写后，完整重建时保留真实函数声明，并按原始调用顺序复位结果，不编造旧外层 ID。实验模式 compact 使用 functions 命名空间下的 wb_calls，输入只接受 JSON 二元组数组。它没有运行 JavaScript 的能力。
- batch 和 typed 的工具链标识来自桥接自身，同一工具链沿用同一轮次，用户开始下个回合才换新轮次。保留 max 等调用方指定的推理档位、auto 摘要和 Lite 的 all_turns。批量协议下的工具增量请求只发送结果、父响应关联和生成选项，不手动拼接摘要或重复回传加密推理。客户端流式显示、摘要和同批结果回传顺序的变化不再使合法父响应失效。
- 参考 [Codex 的 WS 路由](https://github.com/openai/codex/blob/rust-v0.177.4/codex-rs/core/src/client.rs#L1595-L1611)，握手携带当前模型及默认服务层级的 `x-codex-routing-hint`。空闲预连接按模型和凭据版本分配。只有上游握手或明确的 response.metadata 可以提供 `x-codex-turn-state`。它仅在内存中保留，只有同一条连接上经校验的工具续接可沿用。新用户轮次、重建、取消、身份变化和断线都不继承。Rust 不在后台发送额外模型请求。
- 推荐每次逻辑提交使用唯一的 `Idempotency-Key`，原样重试时沿用它。回传工具结果是新提交，应换新键。也支持按顺序选用 `X-Conversation-Message-Id`、`X-Conversation-Request-Id`、`X-Request-Id`。这三种标识与消息历史摘要共同防重。只有相邻的同批结果按调用 ID 规范化。忽略未上送的助手推理摘要、JSON 外层排版和对象键序，保留参数数组顺序、正文与结果内容。升级后仍检查旧版相同请求的收据。
- 在途重复与已交付重复分别返回 409 和错误码 `request_in_flight` 或 `tool_already_released`。工具批次通过终态校验并持久化 15 分钟摘要标记后才下发。重复请求不会清除原会话的父响应。交付状态不明时不自动重放。无稳定标识、换端口或超过防重窗口的重试没有此保障。桥接保护的是工具交付，外部系统仍需自行保证写操作幂等。
- 日志区分 `dial=ready`（提前完成握手）、`joining`（等待同一次握手）、`cold`（现场建连）、`session`（同一会话）和 `fallback`（HTTP）。`handshake_ms` 包含隧道和握手，`wait_ms` 仅统计当前请求等连接的耗时。`release_us` 记录终态交付校验后的本机处理时间，工具批次包含收据提交。
- 每个已验证的 WS 终态附一行 `timing`。时间从提交后开始，用单调时钟记录第一帧、response.created、首个正文、计时帧和终态。按[原生客户端的计时事件](https://github.com/openai/codex/blob/rust-v0.177.4/codex-rs/codex-api/src/endpoint/responses_websocket.rs#L1320-L1347)只提取白名单数值，未返回的字段保持缺失。计时不参与业务顺序判断，不等待额外帧。日志不写入服务端状态内容、鉴权头、提示、回复或工具参数。
- Codex 路由支持内置 GPT 模型。通过公开模型 ID 选择额外的 [Chat 供应商](PROVIDERS_CN.md)。服务层级固定 default。当前公开接口包括健康检查、模型列表、Chat Completions 和桥接统计。模型列表不保证账号具有上游权限。

## 消息兼容和断线排查

2.0.5 修复了取消推理后，新消息可能因空助手历史被本地拒绝的问题。仅当存在后续用户消息，且该助手项无可见内容、工具调用或其他受保护字段时才跳过。不会修改客户端保存的会话，不会自动重放工具。仍在等待的部分工具结果、未知调用 ID 和不支持的语义字段仍按原规则拒绝。

遇到 422 时，可在桥接本地 stderr 查看 `request_rejected`。其中 `reason` 是静态校验原因，`messages` 和 `tools` 是条目数量。不会记录用户文本和工具参数。使用 `bench/guard_local.py --rust-mock <模拟程序> --metadata` 可在回环环境验证取消历史的恢复。

2.0.4 的 Codex 路由会忽略消息级追踪、排队、用量和显示字段，例如 `traceId`、`queuePosition` 和 `messageId`，以及文本块上的 `annotations`。这些信息不会改变同一请求的历史摘要。客户端应继续传递稳定的会话和子代理请求头。消息里的 `agent` 字段不充当身份凭据。语义字段、工具调用 ID、参数和返回值仍严格校验。

工具列表缺失或为空时，显式 `reasoning_effort=none` 映射为 `low`。这也会影响使用该参数的无工具普通对话。它常见于标题与摘要请求。非空工具列表和其他档位保留原值。该逻辑不改变服务层级，也不修改 `tool_choice=none` 的含义。

| 日志信号 | 排查方向 |
|---|---|
| `invalid_chat_request` | 本机 422，检查语义字段和工具批次完整性 |
| `upstream_response_failed` | 上游拒绝或中途失败。查看相邻的 `response_failure` 分类，如参数、上下文或限流 |
| `websocket_closed_or_invalid` | 对照 `ws_read_failure` 的静态分类，如 TCP 重置、对端关闭、协议错误或容量限制 |
| `invalid_response_frame` | 响应解析或终态校验失败，查看 `malformed_json`、`invalid_item`、`invalid_terminal` 等分类 |

日志不记录原始错误消息、请求正文、用户标识或 WebSocket 关闭原因文本。断线后如果提交状态不明，桥接不会自动重放工具。应先确认外部操作是否完成。

## 首轮请求

无工具 Astra 纯文本使用 Lite，显式 `tool_choice: auto` 与默认写法等价。`tool_choice: none` 继续禁止工具。实际工具清单由客户端决定，桥接不会自行添加函数或发送 generate=false 预热。见[单变量测试与首轮实测](FIRST_TURN_CN.md)。

## 续轮首字诊断

2.0.1 在按密钥隔离的 `GET /v1/bridge/stats` 中增加 `codex_text_followups`。独立保留最近 256 次已完成、有正文且成功增量续接的流式用户轮次。工具回传有独立窗口，未进入本统计的失败请求另查 `turn_failed` 静态错误码。

- `before_submit_us` 记录本机请求头准入至提交上游。日志中的 `queue_us`、`upload_us`、`admission_us`、`dispatch_us` 是该时段内依次经历的四段，包含鉴权排队、收包、校验及构造提交。发生父响应重建时，`rebuilt` 为 true，提交时间包含首次尝试。
- `upstream_to_text_us` 记录 WS 写完后等到首个非空正文帧的时间。`text_projection_us` 为从收到该帧到编码好流式事件的本地耗时，未包含客户端读取。两项均以微秒计。
- `server_total_ms` 是上游报告的整轮时长，单位毫秒。该字段可能缺失，不可与首字阶段相加。见[续轮首字分段报告](FOLLOWUP_CN.md)。

## 出站诊断

2.0.2 的 WS 库固定到与 Codex CLI 0.177.4 一致的 Git 提交，首次构建需能下载 Git 依赖。保持默认服务档位。通过已有本机代理建立隧道时，若实际请求等待的连接在 1.5 秒后仍没有建好 TCP、CONNECT 与 TLS，可额外尝试一次同代理、同目标的 TLS 连接。全进程每 30 秒最多触发一次。不会重复提交模型请求。直连与其他 Chat 供应商不使用此逻辑。

- `dial` 的 `tcp_us`、`connect_us`、`tls_us`、`upgrade_us` 为胜出连接的分段耗时。路径 single 表示常规连接，primary 和 alternate 表示触发竞争后胜出的连接。`handshake_ms` 包含整段拨号等待，避免重复相加。
- `timing` 的 `wire_bytes` 为本次 WS 写入到底层套接字的字节数，线上包含 TLS 开销。`send_us` 包括等待可写、必要的压缩和刷新缓冲区。`first_read_us` 是刷新后首次从底层套接字读到新数据的时间，可能包含控制消息。`first_frame_ms`、`created_ms`、`text_ms` 分别对应首个 WS 文本帧、创建事件和首段正文。
- `deflate` 表示握手协商结果。未协商成功的普通连接仍可继续。压缩开关不改变推理参数或额度。[网络对照报告](NETWORK_CN.md)

## 可复现实验

构建服务只需 Rust 工具链。以下辅助脚本使用 Python 3.10+。离线 WebSocket 测试需要 `websockets` 14 或更高版本。为防止误用，模拟构建只允许本机模拟上游。Windows 下在项目根目录执行以下命令。

```powershell
python -B bench/bench_three.py --self-test
cargo build --release --locked --features mock --target-dir target/mock
$mock = "target/mock/release/workbuddy-rs.exe"
python -B bench/trace_tools.py --rust-only --rust-mock $mock --rows 1800
python -B bench/bench_compression.py $mock
python -B bench/trace_first.py --rust-mock $mock
python -B bench/guard_local.py --rust-mock $mock --expiry --reaper --dial --routing --idle --admission --metadata
python -B bench/recover_local.py --rust-mock $mock
python -B bench/soak_local.py --rust-mock $mock --seconds 360 --sessions 12 --delay-ms 60 --pause-ms 50 --reorder-every 2
python -B bench/stress_local.py --clients rust --rust-mock $mock --sessions 8 --turns 20 --payload-kib 1024
```

### 三端线上对照

此测试会消耗正常额度。使用可信的独立 Go wb8 和 Rust 2.0.0 对照进程，各自绑定不同回环端口，准备可执行的 Codex CLI。仅在测试进程中设定本机桥接密钥 `WB_BENCH_KEY`。如果 Go 使用不同的入口密钥，还可设置 `WB_BENCH_GO_KEY`。三端的上游账号需要事先对齐。不要在脚本、文档或提交中写入凭据。

```powershell
python -B bench/bench_three.py --native-timing --rust-pid <Rust进程号> --rust-port <Rust端口> --go-pid <Go进程号> --go-port <Go端口> --seed 26122403 --groups 3 --rows 1800 --sample-ms 40
```

`--rust-only` 只比较 Rust 和原生，`--tools-only` 只测双工具任务。原生线程准备计时单列。工具测试结果必须包含两次独立查表，分别得到 19、23，最后答 42。桥接按同一批次判断并行，原生按动态工具的活动区间重叠判断。

原生计时只在专用进程内开启，按线程和轮次关联，输出不含真实标识。缺失、歧义或未匹配的计时记录会另行统计。工具后段和真实上游总时长的差值包含传输和测量边界差异。不要将累计 token 或引擎调用次数逐帧相加。

[Go wb8 的源码](https://github.com/Kamisamakk/CLIProxyAPI/tree/codex/workbuddy-next)单独维护。脚本只在明确选择 Go 对照时使用外部 Go 进程。原始的 Go 离线测试夹具可在[迁移前的基准脚本](https://github.com/Kamisamakk/CLIProxyAPI/blob/5f5e7d157ac5a0266a859ba6af30401c9c249a3c/workbuddy-rs/bench/stress_local.py)中查阅。


## 跨版本检查

将 2.0.4 和 2.0.5 分别编译为独立模拟程序。使用 `python -B bench/guard_local.py --rust-mock <2.0.5模拟程序> --previous-mock <2.0.4模拟程序> --idle --admission --routing --expiry --reaper --dial` 验证升级和回滚。两个进程轮流打开同一份临时防重库，不会操作生产收据。
