# WorkBuddy 的 Codex 传输优化

`codex/workbuddy-h2` 基于 [CLIProxyAPI v8.1.31](https://github.com/router-for-me/CLIProxyAPI/releases/tag/v8.1.31)。这个分支保留 WorkBuddy 使用的 OpenAI Chat Completions 流式接口。它复用已验证的 HTTP/2 连接，减少连续工具调用中的代理和 TLS 建连开销。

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
go test ./internal/runtime/executor -run '^TestCodex(UpstreamCompression|Executor_Compress|CompressionContentEncoding)' -count=1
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

## 边界

这个分支仍逐轮转发完整上下文。[原生 Codex 客户端](https://github.com/openai/codex/blob/main/codex-rs/core/src/client.rs) 还可以在同一 WebSocket 上验证请求前缀、关联上一轮响应并只发送增量。WorkBuddy 的 Chat Completions 消息需要额外的历史和工具结果校验。请勿直接在不同会话间复用响应 ID。
