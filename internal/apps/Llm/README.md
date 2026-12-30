# 智能回复与媒体识别

客户端在聊天工具栏点开智能回复时只生成本地常用回复。用户看到提示并点击「生成建议」或「换一批」后，才会请求带 JWT 的 `POST /ai/suggest`。点选建议只写入草稿。

## 部署

更新 llm-rpc 后再更新 llm-api。客户端可通过 `VITE_LLM_SERVER` 指定 API 地址，未设置时复用 `VITE_MESSAGE_SERVER` 所在网关。网关需转发 `/ai/*`。

在 etcd 的 `config/llm.rpc` 中合并以下字段。保留已有服务注册、NATS、MongoDB、OSS、媒体模型、凭据等配置。建议模型的 BaseURL 使用供应商的 API 基础地址，密钥通过现有密钥配置注入。

```yaml
Timeout: 30000
Llm:
  SuggestLlmProvider:
    BaseURL: "${SuggestLlmUrl}"
    ApiKey: "${SuggestLlmApiKey}"
    Model: "${SuggestLlmModel}"
    Timeout: 25
Media:
  Sessions: ["*"]
```

- `Media.Sessions` 为空或缺省时关闭后台识别。指定 ID 列表只匹配对应服务端 session_id。带引号的 `"*"` 匹配全部单聊和群聊，和 ID 混用时也生效。部分匹配如 `123*` 无效。
- 后台识别独立于用户点击。开启通配符后，所有会话中新到的图片、语音任务都可交给已配置的识别服务。仍需匹配未撤回的消息和合法的存储对象，不主动扫描历史文件。
- `Llm.SuggestLlmProvider.Prompt` 可省略。自定义时要求模型返回 `{"suggestions":["回复一","回复二","回复三"]}`。模型请求超时单位为秒，服务超时单位为毫秒。

在 `config/llm.api` 中保留鉴权、LlmRpc 等已有配置，加入成员校验依赖。以下地址适用于同一命名空间，亦可沿用其他 API 的服务发现配置。

```yaml
Timeout: 30000
MessageRpc:
  Endpoints: ["message-rpc:10006"]
GroupRpc:
  Endpoints: ["group-rpc:10001"]
```

## 上下文边界

客户端按时间顺序提交当前会话至多 20 条消息。图片和语音只提交消息 ID。服务端通过 MessageRpc 校验单聊双方，通过 MessageRpc 和 GroupRpc 校验群成员身份。无法确认成员身份、识别关闭、结果未完成时，跳过对应媒体。读取仍限定在一个具体会话内，且排除撤回消息。

模型输入每条最多 1000 个字符，总计最多 8000 个字符，优先保留最近的消息。识别结果只作为对话上下文，接口仅返回候选回复。无候选或请求失败时，客户端保留本地常用回复。
