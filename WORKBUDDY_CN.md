# WorkBuddy 的 Codex 传输优化

[Go 稳定分支](https://github.com/Kamisamakk/CLIProxyAPI/tree/codex/workbuddy-next) 合入了 [CLIProxyAPI v8.1.32](https://github.com/router-for-me/CLIProxyAPI/releases/tag/v8.1.32)。需要保持原缓存键行为时，可选 [基于 v8.1.31 的连接复用版](https://github.com/Kamisamakk/CLIProxyAPI/tree/08aaa716a23145e7518c687ebb6f46081a443890)。两版都沿用 WorkBuddy 的 OpenAI Chat Completions 流式接口。

## wb8 的顺序和交付保障

仅作用于有可靠对话身份的 WorkBuddy GPT 流式 Chat 请求。用户仍通过本机 HTTP 接口调用，工具授权、参数业务校验和执行都留在客户端。

1. **按会话排队。** 同一调用方、对话和代理按进入队列的顺序交付。每个队列最多等待 8 项，进程内排队请求体合计上限 128 MiB。队头取消会交给下一项，等待中的请求取消会移出队列。不同对话、不同子代理独立处理。
2. **校验上游事件。** 检查响应 ID、续接父 ID、事件序号、输出位置、工具 ID 和参数。允许多个工具交错生成、按不同顺序完成，允许缺失序号和合法跳号。发现矛盾时放弃当前连接和续接依据，不换账号重放本轮。握手失败或生成前明确拒绝声明时仍可按原策略回退。
3. **先收齐再发布。** 正文与思考可以继续流式传输。工具参数先收齐，只有工具 ID 和索引完整、终态正确且流无尾部错误时，才将整组工具放在同一个 SSE JSON 事件中。工具终态、用量和 `[DONE]` 与该事件共同写入。取消、空流、参数冲突或尾部失败不发送伪成功。
4. **防止重复下发。** 写出任何可执行工具前，按调用方与会话记录一枚 15 分钟的发送标记。显式 `Idempotency-Key` 优先，否则取 `X-Conversation-Message-Id` 或 `X-Request-Id`，并与请求体摘要绑定。不使用可跨轮复用的根 ID 或跟踪 ID。没有这些标识时不推断重复请求。纯文本不写工具标记。

启用本机 bbolt 时标记可以跨进程重启。标记只含摘要和状态，不存正文、参数或密钥。未使用本机 bbolt 时，防重只在当前进程内生效。客户端收到指令后是否执行，桥接无法直接确认。写入和刷新失败也可能已有字节送达，所以宁可保留标记，不会静默发送第二批工具。

| 状态 | 含义和处理 |
|---|---|
| 409 | 同一个工具请求已进入发送阶段，接收状态可能不明确。先核对客户端工具执行记录，不要直接改 ID 重发。 |
| 422 | 批次参数、工具 ID 或尾部结果缺失、重复或不匹配。核对当前批次，不要用其他轮次的结果补齐。 |
| 429 | 该会话队列或总等待内存已满。等待运行中的任务结束。 |
| 503 | 发送标记存储不可用。检查本机存储状态。 |

若已经发送 SSE 响应头，后续错误可能以流内错误返回。单次写入不等于网络原子送达，更不意味着外部工具能保证精确执行一次。升级时先排空活动请求并观察连接关闭，不能把访问日志的 200 当成客户端确认。

## wb7 的批量工具协议

在受支持的 GPT-6.3 Astra 流上，桥接按 [Codex 原生输入结构](https://github.com/openai/codex/blob/rust-v0.177.4/codex-rs/core/tests/suite/responses_lite.rs) 组织工具和开发者消息。WorkBuddy 仍看到普通的 Chat 工具调用。无工具时沿用原来的文字流。

1. 校验原始 Chat 函数、翻译结果、最终可用函数和并行策略。严格模式、命名空间、延迟加载、强制工具选择、外部引用、结构化输出、显式文本选项或自定义载荷规则不启用批次。工具配置不支持时，整组走兼容路径。
2. 将普通函数的名称、说明和参数结构封装成输入开头的 `additional_tools`。模型只看到一个 `workbuddy_batch` 函数，可以一次返回 1 至 16 个独立调用。工具名称及 JSON 结构由桥接检查，工具参数的业务校验、授权与执行仍归 WorkBuddy。桥接不运行模型生成的代码。
3. [Lite 的上游并行标志](https://github.com/openai/codex/blob/rust-v0.177.4/codex-rs/core/src/client.rs#L1348) 为 false，所以上游每次生成一个批次。只有收到完整有效的终态后，桥接才按原调用顺序拆为多条独立的下游工具调用。任一项未声明、参数不是对象、出现重复键、整批重复动作或超过上限时整批拒绝。大批次可能增加看到第一项的等待时间。
4. 按合成调用 ID 收集结果，校验后使用上游原始批次 ID 回传单条有序结果。无法确认历史时使用全量上下文。图片等不能无损合并为字符串的数据走完整请求。未确认送达的请求不自动重放。

批次使用 `tool_choice=auto`、`reasoning.context=all_turns` 和 `text.verbosity=low`。简洁度影响表述长短，推理档位和服务层级不变。保留原系统文本，不复制 Codex 的内置系统指令、执行环境或工具权限。不额外请求模型预热。

批次被上游明确拒绝或无法完整校验时，对该会话暂缓批次 10 分钟。只有确认未开始生成且上游明确拒绝声明时才在同轮回退，错误批次不直接重放。设置进程变量 `CLIPROXY_WORKBUDDY_TOOLS=repeat` 再启动可关闭批次及工具声明复用。日志中 `batch=true` 表示本轮启用该协议，`tool_ms` 等到批次校验完成才会记入。

## WebSocket 长连接与增量上下文

WorkBuddy 仍发送完整的 Chat Completions 历史。桥接只为可验证的 WorkBuddy 对话保留上游 Responses WebSocket，最多 16 条连接，空闲 150 秒后回收。账号、授权、模型、代理、调用方和对话共同决定连接归属。HTTP 入口先按会话排队，每条连接只处理一个正在生成的回复。执行器遇到其他分支占用或容量已满时可回退独立的 HTTP/2 流。

| 日志模式 | 上游发送的内容 |
|---|---|
| `full` | 完整请求。首次、重连、参数或历史变化时使用 |
| `delta` | 上一条成功响应的 ID 和新增用户消息 |
| `tool_delta` | 上一条成功响应的 ID 和完整的一组新增工具结果，按调用 ID 对齐 |
| `http` | HTTP 后备通道，发送完整历史 |

续接记录只保留响应和批次关联 ID、计数和摘要。桥接核对完整历史前缀、可见输出以及工具定义、模型、推理档等非输入参数。普通路径按原 ID 分发，批次路径为每项派生独立 ID。仅在所有调用都恰好返回一次时进行工具增量续接。工具权限、执行及副作用仍由 WorkBuddy 管理。

### wb6 兼容路径的工具声明和输入开销

在 `gpt-6.3-astra` 上，wb6 使用两条保守的适配规则。它们保留客户端的推理档位、并行选项和实际内容。

- 对至少 8 KiB 的普通函数工具集合，完整帧在输入开头通过 `additional_tools` 声明。后续只有在连接、历史和所有非输入字段一致的情况下，才引用上一轮并省去重复声明。换工具、改参数或重连会完整重发。命名空间、延迟加载、混合工具或强制指定工具保持原接口。明确拒绝声明且尚无输出时，允许走完整 HTTP 后备路径。
- 对小于 8 KiB 的普通函数工具集合，若只有一条开头的纯文本系统指令，长度不超过 4 KiB，且没有配置请求改写，则把它的原文放在 Responses 的 `instructions` 字段。已有指令、多条系统消息、开发者消息、具名消息及内容不匹配时保留原格式。该规则限于对应的 WorkBuddy WebSocket 流。

批次内的异步结果先按调用 ID 配对，再以模型发出调用的顺序构造增量。桥接验证下一次历史使用的是客户端原始顺序。桥接不执行工具，也不主动重放已经发给客户端的调用。可设置进程变量 `CLIPROXY_WORKBUDDY_TOOLS=repeat` 关闭这两条适配规则，保留原来的逐轮工具声明。设为 `inline` 可在测试时强制尝试把小集合也放到首帧。普通并行函数工具没有强制启用要求关闭并行选项的 Lite 路由。

追加历史的检查复用已验证的摘要。对紧跟在旧输入后的短增量，重新校验旧字节和前后设置，只解析新增项。布局变化和长增量使用完整解析。内存中的 WebSocket 日志采用请求独享的追加缓冲，发布给读取方的切片限制为当前长度，避免每帧重新复制旧内容。完整日志的开关和格式不变。

如果上游明确报告上一条响应不存在，且此轮还没有可见输出或工具事件，桥接可以退回完整 HTTP 请求。写入或读取时断线且送达状态未知，桥接不主动重放。取消或未正常结束的轮次会关闭对应连接。

进程环境变量 `CLIPROXY_WORKBUDDY_TRANSPORT` 留空即启用上述策略。设为 `ws-full` 可保留连接并逐轮发送完整历史，设为 `http` 可关闭此分支对 WorkBuddy 的自动 WebSocket 路由。原有显式上游协议配置仍按其规则执行。

## HTTP 后备与缓存

同一路由的多个请求同时到达时，可以共用第一次建连。等待只覆盖代理拨号、TLS 握手和协议协商。取得 HTTP/2 连接后，各自发送独立的 POST，无需等前一轮模型输出。不同账号或代理独立建连。遇到取消、连接不可用、并发流已满或仅支持 HTTP/1.1 时，调用方可以退出等待或另建连接。

WorkBuddy 发来的合法 `X-Conversation-Id` 可用于区分同一调用方的不同对话。显式 `prompt_cache_key` 和原有高优先级会话标识继续优先。只有请求头中的 UUID 与最终会话身份一致时才派生会话缓存键。不同调用方、不同对话和可识别的子代理使用不同键。它用于优化缓存路由，不能代替认证和数据访问控制。正在运行的长会话第一次切换时可能需要重新建立缓存。

## 运行条件

- 下游使用 `POST /v1/chat/completions`、`stream: true`，发送 `X-Client-Product: WorkBuddy`，模型名以 `gpt-` 开头。
- 上游使用原有 Codex OAuth 凭据和标准 Responses 地址。代理、凭据 ID、账号或授权变化后重新建连。HTTP/1.1 协商沿用原逻辑。
- HTTP/2 连接池最多保存 8 个路由，连接空闲 35 秒后回收。取消单个流不强制关闭其他流，传输层不自行重放 POST。
- 保留现有推理档位、服务层级、工具和输出预算。首次连接仍需握手，模型推理、工具耗时和上下文长度仍会影响首字时间。

## 构建与检查

使用项目要求的 Go 版本，在仓库根目录执行以下命令。

```sh
go mod verify
go test ./sdk/api/handlers ./sdk/api/handlers/openai -run 'WorkBuddy|WebsocketBootstrap|WebsocketTurn|ForwardStream' -count=3
go test ./internal/runtime/executor/helps -run 'Test(WorkBuddy|APIWebsocket|NewUtlsHTTPClient|UtlsRoundTripper|FallbackRoundTripper)' -count=1
go test ./internal/runtime/executor -run '^Test(WorkBuddy|Codex(PromptCache|ExecutorCacheHelper|UpstreamCompression|Executor_Compress|CompressionContentEncoding))' -count=1
go test ./internal/runtime/executor/helps -run '^$' -bench 'BenchmarkAPIWebsocketTimeline|BenchmarkWorkBuddyDelta' -benchmem -count=3
go build -trimpath -o cli-proxy-api-wb ./cmd/server
```

Windows 可将输出名设为 `cli-proxy-api-wb.exe`。先在空闲的本机端口验证，再切换已有服务。避免两个实例同时占用同一份 bbolt 文件。保留原二进制与启动参数以便回退。

## 配置与验证

下列是可选的 HTTP 请求压缩配置片段。WebSocket 独立协商消息压缩。合并到原有配置相应层级，保留原有认证、代理和端口设置。

```yaml
upstream:
  codex:
    upstream-request-compression: true
    upstream-request-compression-min-bytes: 16384
```

在同一会话连续发送两个请求。应用日志中 `workbuddy-ws-timing` 或 `workbuddy-h2` 的 `reused=true` 表示复用成功。`inline_tools=true` 表示本轮将工具放入输入历史或已经从上轮继承。`full_bytes` 和 `frame_bytes` 分别为原始完整数据和实际构造的 WebSocket JSON 长度，均未计算网络压缩和协议开销。早期版本把后者称作 `wire_bytes`。

| WebSocket 耗时字段 | 含义 |
|---|---|
| `prepare_ms`、`setup_ms`、`frame_ms`、`write_ms` | 依次记录请求准备、取得连接、构帧及日志、写入完成的分段耗时 |
| `event_ms`、`output_ms` | 从写入完成到收到首个载荷、首个非空内容或工具参数的时间 |
| `text_ms`、`tool_ms` | 从写入完成到正文首段、首个工具参数片段的时间。缺少参数片段时用已完成的工具项 |
| `total_ms` | 本次执行器尝试的总时间。之前的凭据选择及失败尝试另计，入口总耗时看同一请求的访问日志 |

首个事件、输出、正文和工具均相对写入完成计时，不能相加。未出现的事件记作 -1。工具参数首片不一定可以执行，端到端测试脚本另测首次获得完整参数的时间。

## 复现关键场景

1. 执行 `go test ./internal/runtime/executor/helps -run '^TestWorkBuddyColdBurst$' -count=20`。用内存连接模拟 12 个请求同时等待建连。每轮应只调用一次拨号函数，服务端收到 12 个独立请求。这个测试验证并发行为，不预测模型吞吐。
2. 用同一调用方按 A、B、A 顺序发送三次请求。A 和 B 各使用一个固定的会话 UUID，省略显式缓存键和其他会话标识。前后两次 A 的缓存键应相同且与 B 不同。测试代码也覆盖替换调用方、子代理、无效标识与显式覆盖。
3. 对照测试时固定模型、推理档位、工具定义、输入长度、输出预算和服务层级。冷启动与已建连请求分别统计。只记录时延、字节数、命中率和状态，不发布请求全文或授权文件。

## 原生客户端配对测速

需要已经登录的 Codex CLI、Python 3.10+ 和运行中的本地桥接。在当前进程环境中提供本机桥接客户端密钥 `WB_BENCH_KEY`。以下命令会产生真实请求并消耗正常额度。脚本固定 `default` 服务层级。

```sh
python -B test/workbuddy_latency.py --mode paired --effort max --pairs 4 --turns 3 --rows 1800 --seed 261221 --port 8317
python -B test/workbuddy_tools.py --mode paired --pairs 4 --rows 1800 --seed 261225 --port 8317
```

每组交替首发客户端，使用相同的合成指令、历史、问题和预期答案。原生端通过常驻 Codex app-server 创建临时线程，单列线程初始化时间。桥接端直接调用 WorkBuddy 的 HTTP 接口，跳过界面。两边内置工具与环境不同，应同时查看实际输入 token。正文首字指首个非空正文片段，不含心跳、思考摘要和 HTTP 响应头。

协议设计可对照 [Codex 客户端](https://github.com/openai/codex/blob/main/codex-rs/core/src/client.rs)、[Chat Completions 增量续接](https://github.com/10/chatgpt-codex-proxy/blob/main/docs/TRANSLATION.md#implicit-continuation) 和 [CLIProxyAPI 工具循环方案](https://github.com/router-for-me/CLIProxyAPI/pull/7807)。

## 与 cliproxy-rs 的取舍

以下针对 [cliproxy-rs 986e143](https://github.com/vayungodara/cliproxy-rs/tree/986e1433f3cf12007a9f6c91ec509f02942e30e4) 的静态对照。其[公开基准](https://github.com/vayungodara/cliproxy-rs/blob/986e1433f3cf12007a9f6c91ec509f02942e30e4/docs/BENCHMARKS.md)主要使用本地模拟上游，适合分析转译成本和并发。不能据此估计在线模型首字。

| 维度 | Rust 参考实现 | 本分支 |
|---|---|---|
| HTTP 与 WebSocket | [Codex 执行器](https://github.com/vayungodara/cliproxy-rs/blob/986e1433f3cf12007a9f6c91ec509f02942e30e4/crates/cpa-exec/src/codex.rs#L97-L119) 分开处理 HTTP 流和有状态的下游 WebSocket | 从 WorkBuddy 的 HTTP 请求识别会话，保留客户端 SSE，复用上游 WebSocket |
| 工具结果 | [流与终态核对](https://github.com/vayungodara/cliproxy-rs/blob/986e1433f3cf12007a9f6c91ec509f02942e30e4/crates/cpa-server/src/websocket_requests.rs#L661-L705) 根据调用 ID 合并工具数据 | 只对唯一匹配的调用补齐缺失字段，仅用于内部续接判断。有冲突即废弃续接依据，不改已经交给客户端的调用 |
| 资源上限 | [连接保护](https://github.com/vayungodara/cliproxy-rs/blob/986e1433f3cf12007a9f6c91ec509f02942e30e4/crates/cpa-exec/src/codex_ws.rs#L46-L78) 限制帧、消息和握手拒绝体 | 仅对 WorkBuddy 限制单条入站消息和解压后数据各 64 MiB、握手拒绝体 64 KiB。保留消息过大的 413 语义 |
| 耗时 | [分阶段记录](https://github.com/vayungodara/cliproxy-rs/blob/986e1433f3cf12007a9f6c91ec509f02942e30e4/crates/cpa-server/src/usage_record.rs#L1394-L1413) | 关联入口与单次尝试，分别记录握手、上游事件、首个有效输出、正文和工具。新增计时字段不含正文和授权信息 |
