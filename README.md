# stream-to-nonstream-proxy

一个 OpenAI 兼容代理。**当上游 LLM API 只支持流式（`stream:true`）时**，让客户端可以照常发起非流式请求。

- 客户端发 `stream: true` → **完全透传**上游的 SSE 流（流式直通，实时 flush）
- 客户端发 `stream: false` 或不带 → 代理**强制对上游用流式请求**，收齐全部 chunk 后聚合成标准的 `chat.completion` JSON 一次性返回
- 其它接口（`/v1/models` 等）透明转发

支持基本对话补全、`tool_calls` / function calling（自动拼接分片的 `arguments`）、`reasoning_content` 思考内容、`usage` 统计、多 choice。仅依赖 Go 标准库，无第三方依赖。

## 运行

需要 Go 1.21+。

```bash
UPSTREAM_BASE_URL=https://your-api.com/v1 \
UPSTREAM_API_KEY=sk-xxxxxx \
LISTEN_ADDR=:8080 \
go run .
```

或先编译：

```bash
go build -o proxy .
UPSTREAM_BASE_URL=https://your-api.com/v1 UPSTREAM_API_KEY=sk-xxx ./proxy
```

### 环境变量

| 变量 | 必填 | 说明 |
|------|------|------|
| `UPSTREAM_BASE_URL` | 是 | 上游 base url，**和你给 OpenAI 客户端的 base_url 一样**，通常以 `/v1` 结尾 |
| `UPSTREAM_API_KEY`  | 否 | 设置后会用它覆盖客户端传来的 `Authorization`；不设则透传客户端的 key |
| `LISTEN_ADDR`       | 否 | 监听地址，默认 `:8080` |

## 使用

把你的客户端 base_url 指向代理即可，其余不变：

```python
from openai import OpenAI
client = OpenAI(base_url="http://localhost:8080/v1", api_key="sk-xxx")

# 非流式：上游其实是流式，代理帮你聚合
resp = client.chat.completions.create(
    model="your-model",
    messages=[{"role": "user", "content": "你好"}],
)
print(resp.choices[0].message.content)

# 流式：原样透传
for chunk in client.chat.completions.create(
    model="your-model",
    messages=[{"role": "user", "content": "你好"}],
    stream=True,
):
    print(chunk.choices[0].delta.content or "", end="")
```

## 说明

- 路径映射：客户端的 `/v1/xxx` → 上游 `UPSTREAM_BASE_URL` + `/xxx`。所以 `UPSTREAM_BASE_URL` 要包含 `/v1`。
- 非流式请求转发给上游时会自动加上 `stream_options.include_usage=true`（如果你没传），以便拿到 `usage`。上游不支持该字段通常会忽略，不影响。
- 上游返回非 2xx 时，错误响应原样转发给客户端。
- 兜底：如果上游对强制的流式请求竟然返回了完整 JSON（非 SSE），代理会直接转发，不会出错。

## 制作
Claude Opus 4.7
