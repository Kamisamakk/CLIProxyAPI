# WorkBuddy 的 Codex 传输优化

本分支 `codex/workbuddy-next` 合入了 [CLIProxyAPI v8.1.32](https://github.com/router-for-me/CLIProxyAPI/releases/tag/v8.1.32)。需要保持原缓存键行为时，可选 [基于 v8.1.31 的连接复用版](https://github.com/Kamisamakk/CLIProxyAPI/tree/codex/workbuddy-h2)。两版都沿用 WorkBuddy 的 OpenAI Chat Completions 流式接口。

## 本次迭代

同一路由的多个请求同时到达时，可以共用第一次建连。等待只覆盖代理拨号、TLS 握手和协议协商。取得 HTTP/2 连接后，各自发送独立的 POST，无需等前一轮模型输出。不同账号或代理独立建连。遇到取消、连接不可用、并发流已满或仅支持 HTTP/1.1 时，调用方可以退出等待或另建连接。

WorkBuddy 发来的合法 `X-Conversation-Id` 可用于区分同一调用方的不同对话。显式 `prompt_cache_key` 和原有高优先级会话标识继续优先。只有请求头中的 UUID 与最终会话身份一致时才派生会话缓存键。不同调用方、不同对话和可识别的子代理使用不同键。它用于优化缓存路由，不能代替认证和数据访问控制。正在运行的长会话第一次切换时可能需要重新建立缓存。

## 运行条件

- 下游使用 `POST /v1/chat/completions`、`stream: true`，发送 `X-Client-Product: WorkBuddy`，模型名以 `gpt-` 开头。
- 上游使用原有 Codex OAuth 凭据和标准 Responses 地址。代理、凭据 ID、账号或授权变化后重新建连。HTTP/1.1 协商沿用原逻辑。
- 连接池最多保存 8 个路由，连接空闲 35 秒后回收。取消单个流不强制关闭其他流，传输层不自行重放 POST。
- 保留现有推理档位、服务层级、工具和输出预算。首次连接仍需握手，模型推理、工具耗时和上下文长度仍会影响首字时间。

## 构建与检查

使用项目要求的 Go 版本，在仓库根目录执行以下命令。

```sh
go mod verify
go test ./internal/runtime/executor/helps -run 'Test(WorkBuddy|NewUtlsHTTPClient|UtlsRoundTripper|FallbackRoundTripper)' -count=1
go test ./internal/runtime/executor -run '^TestCodex(PromptCache|ExecutorCacheHelper|UpstreamCompression|Executor_Compress|CompressionContentEncoding)' -count=1
go build -trimpath -o cli-proxy-api-wb ./cmd/server
```

Windows 可将输出名设为 `cli-proxy-api-wb.exe`。先在空闲的本机端口验证，再切换已有服务。避免两个实例同时占用同一份 bbolt 文件。保留原二进制与启动参数以便回退。

## 配置与验证

下列是可选的请求压缩配置片段。合并到原有配置相应层级，保留原有认证、代理和端口设置。

```yaml
upstream:
  codex:
    upstream-request-compression: true
    upstream-request-compression-min-bytes: 16384
```

在同一会话连续发送两个请求。应用日志中 `workbuddy-h2` 的 `reused=true` 表示复用成功。查看 `setup_ms` 了解连接准备耗时，`headers_ms` 包含连接准备和获取上游响应头的时间。两者都不等于用户看到首个内容片段的时间。客户端应另测首字、首个工具调用、完整结束、缓存命中和错误率。

## 复现关键场景

1. 执行 `go test ./internal/runtime/executor/helps -run '^TestWorkBuddyColdBurst$' -count=20`。用内存连接模拟 12 个请求同时等待建连。每轮应只调用一次拨号函数，服务端收到 12 个独立请求。这个测试验证并发行为，不预测模型吞吐。
2. 用同一调用方按 A、B、A 顺序发送三次请求。A 和 B 各使用一个固定的会话 UUID，省略显式缓存键和其他会话标识。前后两次 A 的缓存键应相同且与 B 不同。测试代码也覆盖替换调用方、子代理、无效标识与显式覆盖。
3. 对照测试时固定模型、推理档位、工具定义、输入长度、输出预算和服务层级。冷启动与已建连请求分别统计。只记录时延、字节数、命中率和状态，不发布请求全文或授权文件。

## 技术取舍

这个分支仍逐轮转发完整上下文。[原生 Codex 客户端](https://github.com/openai/codex/blob/main/codex-rs/core/src/client.rs) 还可以在同一 WebSocket 上验证请求前缀、关联上一轮响应并只发送增量。WorkBuddy 的 Chat Completions 消息需要额外的历史和工具结果校验。请勿直接在不同会话间复用响应 ID。

后续可参考 [Chat Completions 增量续接](https://github.com/10/chatgpt-codex-proxy/blob/main/docs/TRANSLATION.md#implicit-continuation) 和 [CLIProxyAPI 的工具循环方案](https://github.com/router-for-me/CLIProxyAPI/pull/7807)。候选实现需要先核对账号、工具定义、模型、推理档和完整前缀。对话分叉、压缩、连接丢失或前缀不匹配时，发送前回到完整上下文路径。若已有流式输出或工具调用，则不能盲目重放。
