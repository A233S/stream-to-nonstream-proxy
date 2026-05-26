// stream-to-nonstream-proxy
//
// 一个 OpenAI 兼容代理：上游 LLM API 只支持流式（stream:true），
// 本代理让客户端可以照常发非流式请求。
//
//   - 客户端发 stream:true  -> 完全透传上游的 SSE 流（流式直通）
//   - 客户端发 stream:false -> 代理强制对上游用流式请求，收齐所有 chunk，
//     聚合成标准的 chat.completion JSON 一次性返回
//
// 支持：基本对话补全、tool calls / function calling、reasoning_content。
// 仅依赖 Go 标准库。
//
// 运行：
//
//	UPSTREAM_BASE_URL=https://your-api.com/v1 \
//	UPSTREAM_API_KEY=sk-xxx \
//	LISTEN_ADDR=:8080 \
//	go run .
//
// 然后把客户端的 base_url 指向 http://localhost:8080/v1 即可。
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"
)

// ---------- 配置 ----------

var (
	upstreamBase string // 上游 base url，应包含 /v1，例如 https://api.com/v1
	upstreamKey  string // 可选：固定的上游 API key，设置后会覆盖客户端的 Authorization
	listenAddr   string
)

// 不设超时：流式响应可能很长
var httpClient = &http.Client{}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	upstreamBase = strings.TrimRight(getenv("UPSTREAM_BASE_URL", ""), "/")
	upstreamKey = os.Getenv("UPSTREAM_API_KEY")
	listenAddr = getenv("LISTEN_ADDR", ":8080")

	if upstreamBase == "" {
		log.Fatal("必须设置环境变量 UPSTREAM_BASE_URL，例如 https://your-api.com/v1")
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", handleChatCompletions)
	mux.HandleFunc("/", handlePassthrough) // 其余接口（/v1/models 等）透明转发

	log.Printf("stream->non-stream 代理已启动")
	log.Printf("  监听: %s", listenAddr)
	log.Printf("  上游: %s", upstreamBase)
	log.Fatal(http.ListenAndServe(listenAddr, mux))
}

// ---------- 请求入口 ----------

func handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "读取请求体失败: "+err.Error())
		return
	}

	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		writeJSONError(w, http.StatusBadRequest, "请求体不是合法 JSON: "+err.Error())
		return
	}

	clientWantsStream, _ := payload["stream"].(bool)

	if clientWantsStream {
		// 流式直通：原样转发，上游本就支持流式
		proxyTransparent(w, r, body)
		return
	}

	// 非流式：强制对上游开启流式，并请求带上 usage
	payload["stream"] = true
	if _, ok := payload["stream_options"]; !ok {
		payload["stream_options"] = map[string]any{"include_usage": true}
	}
	upstreamBody, err := json.Marshal(payload)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "序列化上游请求失败: "+err.Error())
		return
	}

	aggregateAndRespond(w, r, upstreamBody, payload)
}

// 其余接口直接透明转发
func handlePassthrough(w http.ResponseWriter, r *http.Request) {
	var body []byte
	if r.Body != nil {
		body, _ = io.ReadAll(r.Body)
	}
	proxyTransparent(w, r, body)
}

// ---------- 非流式聚合 ----------

func aggregateAndRespond(w http.ResponseWriter, r *http.Request, upstreamBody []byte, reqPayload map[string]any) {
	req, err := newUpstreamRequest(r, upstreamBody)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "构造上游请求失败: "+err.Error())
		return
	}
	req.Header.Set("Accept", "text/event-stream")

	resp, err := httpClient.Do(req)
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, "请求上游失败: "+err.Error())
		return
	}
	defer resp.Body.Close()

	// 上游报错：原样转发错误响应
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		copyResponseHeaders(w, resp)
		w.WriteHeader(resp.StatusCode)
		io.Copy(w, resp.Body)
		return
	}

	// 兜底：万一上游没有按流式返回（直接给了完整 JSON），原样转发
	if !strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "event-stream") {
		copyResponseHeaders(w, resp)
		w.WriteHeader(resp.StatusCode)
		io.Copy(w, resp.Body)
		return
	}

	final, err := aggregateStream(resp.Body, reqPayload)
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, "聚合上游流式响应失败: "+err.Error())
		return
	}

	out, err := json.Marshal(final)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "序列化响应失败: "+err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write(out)
}

// 解析 SSE 流并把所有 chunk 聚合成一个完整响应
func aggregateStream(body io.Reader, reqPayload map[string]any) (*finalResponse, error) {
	scanner := bufio.NewScanner(body)
	// 单个 SSE 行可能很大（长 arguments 等），放大缓冲区
	scanner.Buffer(make([]byte, 0, 1<<20), 16<<20)

	accs := map[int]*choiceAcc{} // choice index -> 累加器
	var respID, model, sysFingerprint string
	var created int64
	var lastUsage json.RawMessage
	chunkCount := 0

	for scanner.Scan() {
		line := strings.TrimRight(scanner.Text(), "\r")
		if line == "" || strings.HasPrefix(line, ":") {
			continue // 空行 / 注释行
		}
		if !strings.HasPrefix(line, "data:") {
			continue // event:/id: 等行忽略
		}
		data := strings.TrimSpace(line[len("data:"):])
		if data == "[DONE]" {
			break
		}

		var chunk chatChunk
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			// 容错：跳过无法解析的 chunk
			log.Printf("跳过无法解析的 chunk: %v", err)
			continue
		}
		chunkCount++

		if chunk.ID != "" {
			respID = chunk.ID
		}
		if chunk.Model != "" {
			model = chunk.Model
		}
		if chunk.Created != 0 {
			created = chunk.Created
		}
		if chunk.SystemFingerprint != "" {
			sysFingerprint = chunk.SystemFingerprint
		}
		if len(chunk.Usage) > 0 && string(chunk.Usage) != "null" {
			lastUsage = chunk.Usage
		}

		for _, ch := range chunk.Choices {
			acc := accs[ch.Index]
			if acc == nil {
				acc = &choiceAcc{toolCalls: map[int]*toolCall{}}
				accs[ch.Index] = acc
			}
			if ch.Delta.Role != "" {
				acc.role = ch.Delta.Role
			}
			if ch.Delta.Content != nil {
				acc.contentSeen = true
				acc.content.WriteString(*ch.Delta.Content)
			}
			if ch.Delta.ReasoningContent != nil {
				acc.reasoningSeen = true
				acc.reasoning.WriteString(*ch.Delta.ReasoningContent)
			}
			for _, tc := range ch.Delta.ToolCalls {
				idx := 0
				if tc.Index != nil {
					idx = *tc.Index
				}
				cur := acc.toolCalls[idx]
				if cur == nil {
					cur = &toolCall{Type: "function"}
					acc.toolCalls[idx] = cur
					acc.toolOrder = append(acc.toolOrder, idx)
				}
				if tc.ID != "" {
					cur.ID = tc.ID
				}
				if tc.Type != "" {
					cur.Type = tc.Type
				}
				if tc.Function != nil {
					cur.Function.Name += tc.Function.Name
					cur.Function.Arguments += tc.Function.Arguments
				}
			}
			if ch.FinishReason != nil {
				fr := *ch.FinishReason
				acc.finishReason = &fr
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if chunkCount == 0 {
		return nil, fmt.Errorf("上游未返回任何数据")
	}

	// 填充默认值
	if respID == "" {
		respID = fmt.Sprintf("chatcmpl-%d", time.Now().UnixNano())
	}
	if created == 0 {
		created = time.Now().Unix()
	}
	if model == "" {
		if m, ok := reqPayload["model"].(string); ok {
			model = m
		}
	}

	// 组装最终响应
	final := &finalResponse{
		ID:                respID,
		Object:            "chat.completion",
		Created:           created,
		Model:             model,
		SystemFingerprint: sysFingerprint,
		Usage:             lastUsage,
	}

	indices := make([]int, 0, len(accs))
	for idx := range accs {
		indices = append(indices, idx)
	}
	sort.Ints(indices)

	for _, idx := range indices {
		acc := accs[idx]
		msg := finalMessage{Role: acc.role}
		if msg.Role == "" {
			msg.Role = "assistant"
		}

		// content：见过 content delta 就输出累加值（哪怕空串），
		// 否则置为 null（典型于纯 tool_calls 响应）
		if acc.contentSeen {
			s := acc.content.String()
			msg.Content = &s
		} else {
			msg.Content = nil
		}

		if acc.reasoningSeen {
			s := acc.reasoning.String()
			msg.ReasoningContent = &s
		}

		if len(acc.toolOrder) > 0 {
			sort.Ints(acc.toolOrder)
			for _, ti := range acc.toolOrder {
				tc := acc.toolCalls[ti]
				if tc.Type == "" {
					tc.Type = "function"
				}
				msg.ToolCalls = append(msg.ToolCalls, *tc)
			}
		}

		finishReason := acc.finishReason
		if finishReason == nil {
			def := "stop"
			finishReason = &def
		}

		final.Choices = append(final.Choices, finalChoice{
			Index:        idx,
			Message:      msg,
			FinishReason: finishReason,
		})
	}

	return final, nil
}

// ---------- 透明转发 ----------

func proxyTransparent(w http.ResponseWriter, r *http.Request, body []byte) {
	req, err := newUpstreamRequest(r, body)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "构造上游请求失败: "+err.Error())
		return
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, "请求上游失败: "+err.Error())
		return
	}
	defer resp.Body.Close()

	copyResponseHeaders(w, resp)
	w.WriteHeader(resp.StatusCode)
	flushingCopy(w, resp.Body)
}

// 边读边写边 flush，保证 SSE 实时性
func flushingCopy(w http.ResponseWriter, src io.Reader) {
	flusher, _ := w.(http.Flusher)
	buf := make([]byte, 4096)
	for {
		n, rerr := src.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if rerr != nil {
			return
		}
	}
}

// ---------- 辅助 ----------

func newUpstreamRequest(r *http.Request, body []byte) (*http.Request, error) {
	// 客户端路径 /v1/xxx -> 上游 upstreamBase + /xxx（upstreamBase 已含 /v1）
	path := strings.TrimPrefix(r.URL.Path, "/v1")
	target := upstreamBase + path
	if r.URL.RawQuery != "" {
		target += "?" + r.URL.RawQuery
	}

	var reqBody io.Reader
	if body != nil {
		reqBody = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, target, reqBody)
	if err != nil {
		return nil, err
	}

	for k, vs := range r.Header {
		if isHopByHop(k) || strings.EqualFold(k, "Content-Length") {
			continue
		}
		// 去掉 Accept-Encoding，让 Go 自行处理 gzip，避免 SSE 拿到压缩字节
		if strings.EqualFold(k, "Accept-Encoding") {
			continue
		}
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	if body != nil {
		req.ContentLength = int64(len(body))
	}
	if upstreamKey != "" {
		req.Header.Set("Authorization", "Bearer "+upstreamKey)
	}
	return req, nil
}

func copyResponseHeaders(w http.ResponseWriter, resp *http.Response) {
	for k, vs := range resp.Header {
		if isHopByHop(k) {
			continue
		}
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
}

func isHopByHop(h string) bool {
	switch strings.ToLower(h) {
	case "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
		"te", "trailers", "transfer-encoding", "upgrade", "host":
		return true
	}
	return false
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{
			"message": msg,
			"type":    "proxy_error",
		},
	})
}

// ---------- 数据结构 ----------

// 上游流式 chunk
type chatChunk struct {
	ID                string          `json:"id"`
	Object            string          `json:"object"`
	Created           int64           `json:"created"`
	Model             string          `json:"model"`
	SystemFingerprint string          `json:"system_fingerprint"`
	Choices           []chunkChoice   `json:"choices"`
	Usage             json.RawMessage `json:"usage"`
}

type chunkChoice struct {
	Index        int     `json:"index"`
	Delta        delta   `json:"delta"`
	FinishReason *string `json:"finish_reason"`
}

type delta struct {
	Role             string          `json:"role"`
	Content          *string         `json:"content"`
	ReasoningContent *string         `json:"reasoning_content"`
	ToolCalls        []toolCallDelta `json:"tool_calls"`
}

type toolCallDelta struct {
	Index    *int           `json:"index"`
	ID       string         `json:"id"`
	Type     string         `json:"type"`
	Function *functionDelta `json:"function"`
}

type functionDelta struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

// 每个 choice 的累加器
type choiceAcc struct {
	role          string
	content       strings.Builder
	contentSeen   bool
	reasoning     strings.Builder
	reasoningSeen bool
	finishReason  *string
	toolCalls     map[int]*toolCall
	toolOrder     []int
}

// 最终（非流式）响应
type finalResponse struct {
	ID                string          `json:"id"`
	Object            string          `json:"object"`
	Created           int64           `json:"created"`
	Model             string          `json:"model"`
	Choices           []finalChoice   `json:"choices"`
	Usage             json.RawMessage `json:"usage,omitempty"`
	SystemFingerprint string          `json:"system_fingerprint,omitempty"`
}

type finalChoice struct {
	Index        int          `json:"index"`
	Message      finalMessage `json:"message"`
	FinishReason *string      `json:"finish_reason"`
}

type finalMessage struct {
	Role             string     `json:"role"`
	Content          *string    `json:"content"` // 无 omitempty：tool_calls 时需输出 null
	ReasoningContent *string    `json:"reasoning_content,omitempty"`
	ToolCalls        []toolCall `json:"tool_calls,omitempty"`
}

type toolCall struct {
	ID       string       `json:"id"`
	Type     string       `json:"type"`
	Function functionCall `json:"function"`
}

type functionCall struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}
