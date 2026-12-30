# 智能回复与媒体识别

客户端默认关闭 AI 功能，用户同意隐私提示后，启用状态按当前账号保存在本机，并同步到同账号的其他窗口。点开智能回复时只生成本地常用回复。用户看到提示并点击「生成建议」或「换一批」后，才会请求带 JWT 的 `POST /ai/suggest`。点选建议只写入草稿。

## 部署

更新 llm-rpc 后再更新 llm-api。客户端可通过 `VITE_LLM_SERVER` 指定 API 地址，未设置时复用 `VITE_MESSAGE_SERVER` 所在网关。网关需转发 `/ai/*`。

在 etcd 的 `config/llm.rpc` 中合并以下字段。保留已有服务注册、NATS、MongoDB、OSS、媒体模型、凭据等配置。智能回复直接使用媒体识别的百炼接口 `Media.Endpoint` 和环境变量 `MEDIA_BAILIAN_API_KEY`。沿用现有业务空间和地域的完整 Chat Completions 地址，不要在配置文件里写入密钥。

```yaml
Timeout: 30000
Llm:
  SuggestLlmProvider:
    BailianModel: qwen3.5-flash
    Timeout: 25
Media:
  Endpoint: https://dashscope.aliyuncs.com/compatible-mode/v1/chat/completions
  Sessions: ["*"]
```

- 示例地址适用于现有北京地域部署。智能回复和媒体识别使用同一个密钥，智能回复不需要 OSS 权限。省略 `Llm.SuggestLlmProvider` 即关闭智能回复。关闭后台识别时保留 `Media.Endpoint` 即可继续使用文字建议。
- `BailianModel` 缺省为 `qwen3.5-flash`，与图片、语音模型分开配置。请求使用非流式 JSON 输出并关闭思考模式。旧版 `BaseURL`、`ApiKey` 和 `Model` 均不再读取，旧配置可以直接升级，确认新版本稳定后再清理部署中的旧变量。
- `Media.Sessions` 为空或缺省时关闭后台识别。指定 ID 列表只匹配对应服务端 session_id。带引号的 `"*"` 匹配全部单聊和群聊，和 ID 混用时也生效。部分匹配如 `123*` 无效。
- 后台识别独立于用户点击。开启通配符后，所有会话中新到的图片、语音任务都可交给已配置的识别服务。仍需匹配未撤回的消息和合法的存储对象，不主动扫描历史文件。
- `Llm.SuggestLlmProvider.Prompt` 可省略。已有配置用作语气和措辞补充，建议移除旧的角色、数量和输出格式要求。服务始终附加 [智能回复规则](rpc/internal/service/prompt.go)，要求模型返回 `{"suggestions":["回复一","回复二","回复三"]}`。模型请求超时单位为秒，服务超时单位为毫秒。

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

模型输入每条最多 1000 个字符，总计最多 8000 个字符，优先保留最近的消息。识别结果只作为对话上下文。如果过滤后没有消息，服务跳过模型调用并返回空列表。最后一条有效消息由本人发送时，保留原消息角色，提示模型以本人口吻补充、澄清或追问。接口仅返回候选回复。无候选或请求失败时，客户端保留本地常用回复。

## 本地验证

在后端仓库根目录执行 `go test -count=1 ./internal/apps/Llm/...`。智能回复测试使用虚构对话、内存 gRPC 和本地 HTTPS 模拟百炼接口，覆盖客户端 Protobuf 请求、角色与媒体上下文、配置兼容性、候选去重及异常响应。无需真实模型密钥。媒体队列集成测试仍需独立的 MongoDB 和 NATS。

需要验证北京地域的真实模型时，在已注入 `MEDIA_BAILIAN_API_KEY` 的环境中临时设置 `LLM_TEST_BAILIAN=1`，执行 `go test -count=1 -run '^TestLiveBailian$' ./internal/apps/Llm/rpc/internal/logic/llm`。该测试使用两组虚构消息，各请求一次 `qwen3.5-flash`，检查能否解析出三条不同的建议，会产生少量模型用量。完成后取消该开关。
