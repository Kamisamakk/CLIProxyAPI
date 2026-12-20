# 配置 OpenAI 兼容供应商

[使用说明](USAGE_CN.md) · [配置示例](examples/providers.example.yaml) · [请求链路](ARCHITECTURE_CN.md)

默认只启用 Codex。现有 GPT 模型 ID、登录和客户端地址保持有效。2.0 新增的是 Chat Completions 上游适配，公开入口仍为 `/v1/chat/completions`。其他供应商需要显式配置和选择，可能使用独立的计费账户。

## 接入步骤

1. 将 [providers.example.yaml](examples/providers.example.yaml) 复制到仓库外的私有位置。把示例地址、模型名和能力改成供应商实际支持的值。基础地址以 API 根路径结尾，例如 `https://api.example.com/v1`，程序追加 `/chat/completions`。
2. 在服务进程环境中设置示例引用的 `EDGE_API_KEY`，在 `WB_RS_PROVIDERS` 中指定配置文件路径。密钥缺失时该供应商不出现在目录中。远程服务必须使用 HTTPS 和独立密钥。回环服务允许 HTTP，可省略密钥引用。程序拒绝把本机客户端密钥当成上游密钥。
3. 仅使用 Chat 服务时设 `codex: false`。可通过 `WB_RS_KEY` 设置本机入口密钥。已指定供应商文件与本机密钥且未显式设置 `WB_RS_CONFIG` 时，允许缺少默认配置文件。修改供应商配置或密钥环境变量后需重启服务。
4. 用本机 Bearer 密钥请求 `GET /v1/models`，确认出现 `edge/chat`。客户端使用该公开 ID，适配器将它映射成示例中的 `demo-model`。按供应商 ID 区分同名模型。请求不接受动态上游地址，程序不会跟随重定向或自动跨供应商重试。

| 字段 | 含义 |
|---|---|
| `id` | 供应商和模型各自的公开名称。供应商名 codex 保留 |
| `model` / `response_models` | 上游模型名及允许上游返回的其他精确名称，例如指定快照 |
| `api_key_env` | 只填写环境变量名。不允许引用 WB_RS_ 前缀的变量 |
| `concurrency` | 每个供应商独立的并发上限，默认 8，可设 1 至 24 |
| `use_proxy` | 远程接口是否使用本机配置中的代理，默认关闭 |
| `stream` | 默认开启。仅支持 JSON 的上游设为 false，桥接可将完整结果转成客户端 SSE |
| `tools` / `parallel` | 分别声明函数调用与并行调用。开启 parallel 必须同时开启 tools |
| `images` / `reasoning` | 声明图片输入和推理档位能力，默认关闭 |

## 客户端约定

- 支持单个候选答案、常用采样参数、输出上限、停止词、seed、文本与 JSON 格式、JSON Schema 和已声明的模型能力。仅允许默认服务档位。未知字段和未开启的能力返回 422。上游仍需实际支持所用参数。
- 普通 Chat 路由向所选供应商发送完整历史。若要切换供应商并隔离原有内容，请开启空白会话。Codex 的父响应、登录、路由状态和客户端鉴权头不会作为 Chat 凭据转发。
- 工具请求推荐同时提供稳定的 `X-Conversation-Id` 和每次逻辑提交唯一的 `Idempotency-Key`。子代理用 `X-Agent-Id` 区分。结果回传使用原会话、新幂等键和原调用 ID。只有稳定会话才有跨轮归属校验。没有会话和可用请求标识的工具请求会返回 400。
- 绑定冲突或重复交付返回 409，请先核对工具执行状态。请求过载或供应商冷却返回 429。流式工具响应需有完整的结束原因和 `[DONE]`，截断、冲突、无效参数均不会交付工具。

## 维护时排空

启动前将 `WB_RS_DRAIN_FILE` 设为本机专用标记文件的绝对路径。正常运行时该文件应不存在。

1. 维护前创建该空文件。新提交返回 503，已接收的工作继续进行。只有当前确实等待且归属符合的工具结果可继续回传。
2. 使用每个本机客户端密钥分别查询 `GET /v1/bridge/stats`，查看 `activity.draining`、`active_requests` 和 `pending_tool_batches`。等待所有调用方的活动与待回传批次都归零。待回传标记最多保留 15 分钟，超时后需自行确认外部工具状态。
3. 停止旧进程，完成维护，移除标记文件再启动。取消维护时直接移除标记即可恢复接单。标记不会自动停服或执行升级。

## 本地验收

```powershell
cargo build --release --locked
python -B bench/providers_local.py --rust-bin .\target\release\workbuddy-rs.exe
```

验收脚本在临时目录启动两个回环 Chat 服务，覆盖同名模型、分片、限流与恢复、重启防重和排空。此测试使用正式构建，不需要真实供应商密钥。
