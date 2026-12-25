package jsonrpc

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// Version 是 JSON-RPC 线协议版本，决定请求信封里的 jsonrpc 字段。
type Version string

const (
	// Version20 是 JSON-RPC 2.0，也是默认版本。
	Version20 Version = "2.0"
	// Version10 是 JSON-RPC 1.0，Bitcoin Core 等节点使用它。
	Version10 Version = "1.0"
)

// OperationBatch 是批次调用在 Transporter.Operation 与选点 Operation 中使用的操作名。
const OperationBatch = "batch"

// emptyParams 是空参数的线上形式：编码为 [] 而不是省略或 null，JSON-RPC 1.0（Bitcoin Core）与 2.0
// 的服务端都能可靠地接受。
var emptyParams = json.RawMessage("[]")

// RawRequest 是尚未绑定请求 ID 的 JSON-RPC 请求，是 BatchRaw 的输入单位：Params 是原始 JSON，
// 发送时原样嵌入请求体，不重新序列化。
type RawRequest struct {
	// Method 是 JSON-RPC 方法名，不得为空。
	Method string `json:"method"`
	// Params 是参数的原始 JSON；为空时按 [] 发送。
	Params json.RawMessage `json:"params,omitempty"`
}

// WireRequest 是已绑定请求 ID 的线上请求。ID 由客户端按调用顺序单调分配，在同一个客户端内唯一。
type WireRequest struct {
	// ID 是请求 ID。
	ID int64 `json:"id"`
	// Method 是 JSON-RPC 方法名。
	Method string `json:"method"`
	// Params 是参数的原始 JSON。
	Params json.RawMessage `json:"params"`
}

// RawResponse 是 JSON-RPC 响应的无损视图：Result 是原始 JSON，不解析成 any，也不重新序列化。
//
// HasResult 区分「result 是 JSON null」与「响应里没有 result 字段」：前者 HasResult 为 true 且
// IsNull 为 true，后者 HasResult 为 false。Error 非 nil 表示响应携带 JSON-RPC 错误对象，或是
// 批次中该请求没有得到响应（此时 Unwrap 到达 ErrNoResult）。
type RawResponse struct {
	// Result 是 result 字段的原始 JSON；响应没有 result 字段时为 nil。
	Result json.RawMessage
	// HasResult 报告响应是否带有 result 字段。
	HasResult bool
	// Error 是响应的错误对象；没有错误时为 nil。
	Error *RPCError
}

// IsNull 报告响应是否是显式的 JSON null（`"result": null`）。响应缺少 result 字段或带有错误对象时
// 返回 false。
func (r RawResponse) IsNull() bool {
	return r.HasResult && isJSONNull(r.Result)
}

// UnmarshalJSON 解析单个 JSON-RPC 响应对象，原样保留 result 与 error；data 不是响应对象时返回
// 包装 ErrMalformedResponse 的错误。
func (r *RawResponse) UnmarshalJSON(data []byte) error {
	parsed, err := decodeEnvelope(data)
	if err != nil {
		return err
	}
	*r = parsed.response
	return nil
}

// envelope 是解码后的单个响应对象：response 是对外可见的无损视图，id 是响应携带的原始 id。
type envelope struct {
	response RawResponse
	id       json.RawMessage
	hasID    bool
}

// matchesRequest 报告响应能否关联到 ID 为 want 的请求：id 与请求一致；id 缺失或为 null 的错误响应
// （JSON-RPC 规定服务端对解析失败、无效请求以 null id 应答）只要带有错误对象也接受。
func (e *envelope) matchesRequest(want int64) bool {
	id, ok := e.requestID()
	if !ok {
		return e.response.Error != nil
	}
	return id == want
}

// requestID 返回响应对应的请求 ID：数值与数字文本都接受；id 缺失、为 null 或不是整数时返回 0 与 false。
func (e *envelope) requestID() (int64, bool) {
	if !e.hasID {
		return 0, false
	}
	text := strings.TrimSpace(string(e.id))
	if strings.HasPrefix(text, `"`) {
		var quoted string
		if err := json.Unmarshal([]byte(text), &quoted); err != nil {
			return 0, false
		}
		text = strings.TrimSpace(quoted)
	}
	id, err := strconv.ParseInt(text, 10, 64)
	return id, err == nil
}

// encodeParams 把 Call 与 BatchElem 的 params 规范成线上原始 JSON。nil、编码结果为 null 的值
// （nil 切片、nil map、nil 指针）与原始 null 一律编码为 []；json.RawMessage 原样嵌入，不重新
// 序列化，只校验它是合法 JSON；其余值经 json.Marshal。method 只用于错误文本。
func encodeParams(method string, params any) (json.RawMessage, error) {
	if params == nil {
		return emptyParams, nil
	}
	if raw, ok := params.(json.RawMessage); ok {
		raw = bytes.TrimSpace(raw)
		switch {
		case len(raw) == 0 || isJSONNull(raw):
			return emptyParams, nil
		case !json.Valid(raw):
			// 不回显参数内容：它可能携带签名、密钥等敏感数据。
			return nil, fmt.Errorf("jsonrpc: params for %s is not valid JSON", method)
		}
		return raw, nil
	}
	encoded, err := encodeJSON(params)
	if err != nil {
		return nil, fmt.Errorf("jsonrpc: marshal params for %s: %w", method, err)
	}
	if isJSONNull(encoded) {
		return emptyParams, nil
	}
	return encoded, nil
}

// wireEnvelope 是请求在线上的信封。
type wireEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      int64           `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

// encodeRequests 把已绑定 ID 的请求编码成请求体：只有一个请求时是对象，多个时是数组。参数为空时
// 写成 "params": []；json.RawMessage 参数原样出现在请求体里，只去掉 token 之间的空白。
func encodeRequests(version Version, reqs []WireRequest) ([]byte, error) {
	if len(reqs) == 1 {
		return encodeJSON(newWireEnvelope(version, reqs[0]))
	}
	envelopes := make([]wireEnvelope, len(reqs))
	for i, req := range reqs {
		envelopes[i] = newWireEnvelope(version, req)
	}
	return encodeJSON(envelopes)
}

// newWireEnvelope 用协议版本 version 构造 req 的线上信封。
func newWireEnvelope(version Version, req WireRequest) wireEnvelope {
	params := req.Params
	if len(params) == 0 {
		params = emptyParams
	}
	return wireEnvelope{JSONRPC: string(version), ID: req.ID, Method: req.Method, Params: params}
}

// encodeJSON 输出紧凑 JSON，并关闭 HTML 转义：json.RawMessage 不会被改写，字符串里的 < > & 也
// 保持原样。返回的切片不带 Encoder 追加的换行。
func encodeJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

// decodeEnvelope 解析单个 JSON-RPC 响应对象。data 必须是一个 JSON 对象；error 字段存在且不是 null
// 时必须是能解析出 code 与 message 的错误对象，否则返回包装 ErrMalformedResponse 的错误。
func decodeEnvelope(data []byte) (*envelope, error) {
	data = bytes.TrimSpace(data)
	if len(data) == 0 || data[0] != '{' {
		return nil, fmt.Errorf("%w: response is not a JSON object", ErrMalformedResponse)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrMalformedResponse, err)
	}
	result, hasResult := fields["result"]
	id, hasID := fields["id"]
	parsed := &envelope{
		response: RawResponse{Result: result, HasResult: hasResult},
		id:       id,
		hasID:    hasID,
	}
	if rawError, hasError := fields["error"]; hasError && !isJSONNull(rawError) {
		parsed.response.Error = new(RPCError)
		if err := json.Unmarshal(rawError, parsed.response.Error); err != nil {
			return nil, fmt.Errorf("%w: invalid error object: %w", ErrMalformedResponse, err)
		}
	}
	return parsed, nil
}

// decodeBatch 把批次应答关联回请求顺序：响应可以以任意顺序返回，按 id 对回 reqs 的下标。
// 没有得到响应、或应答里既没有 result 也没有 error 的请求，在该下标得到 Error 解包到 ErrNoResult
// 的错误项；应答不是数组、为空数组、含重复或未请求的 id、或元素不是响应对象时，返回包装
// ErrInvalidBatchResponse 的批次级错误。
func decodeBatch(body []byte, reqs []WireRequest) ([]RawResponse, error) {
	body = bytes.TrimSpace(body)
	if len(body) == 0 || body[0] != '[' {
		return decodeBatchObject(body, reqs)
	}
	var elements []json.RawMessage
	if err := json.Unmarshal(body, &elements); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidBatchResponse, err)
	}
	if len(elements) == 0 {
		return nil, fmt.Errorf("%w: response array is empty", ErrInvalidBatchResponse)
	}
	responses := make([]RawResponse, len(reqs))
	filled := make([]bool, len(reqs))
	index := requestIndex(reqs)
	for _, element := range elements {
		parsed, err := decodeEnvelope(element)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidBatchResponse, err)
		}
		id, ok := parsed.requestID()
		at, requested := index[id]
		if !ok || !requested || filled[at] {
			return nil, fmt.Errorf("%w: duplicate or unknown response id %d", ErrInvalidBatchResponse, id)
		}
		responses[at], filled[at] = completeItem(parsed.response, reqs[at]), true
	}
	for i, req := range reqs {
		if !filled[i] {
			responses[i] = RawResponse{Error: missingResponse(i, req)}
		}
	}
	return responses, nil
}

// requestIndex 建立请求 ID 到下标的映射；同一个批次的 ID 互不相同。
func requestIndex(reqs []WireRequest) map[int64]int {
	index := make(map[int64]int, len(reqs))
	for i, req := range reqs {
		index[req.ID] = i
	}
	return index
}

// missingResponse 为批次中没有得到应答的请求合成错误项，其 Unwrap 到达 ErrNoResult。
func missingResponse(index int, req WireRequest) *RPCError {
	return &RPCError{
		Message: fmt.Sprintf("no response for request %d (%s)", index+1, req.Method),
		cause:   fmt.Errorf("%w: request %d (%s, id %d) got no response in batch", ErrNoResult, index+1, req.Method, req.ID),
	}
}

// completeItem 把「有 id、却既没有 result 也没有 error」的应答项补成包装 ErrNoResult 的错误项：它不是
// 成功应答，与单次应答和批次中缺失的应答保持同一口径。其余应答项原样返回。
func completeItem(response RawResponse, req WireRequest) RawResponse {
	if response.HasResult || response.Error != nil {
		return response
	}
	return RawResponse{Error: resultlessResponse(req)}
}

// resultlessResponse 为「应答既没有 result 也没有 error」的请求合成错误项，其 Unwrap 到达 ErrNoResult。
func resultlessResponse(req WireRequest) *RPCError {
	return &RPCError{
		Message: fmt.Sprintf("response for %s has neither result nor error", req.Method),
		cause:   fmt.Errorf("%w: response for %s has no result field", ErrNoResult, req.Method),
	}
}

// decodeBatchObject 处理批次请求得到单个响应对象的情况：它是服务端对整批的失败应答（如无效请求，
// JSON-RPC 规定此时以单个响应对象应答）时返回其中的错误对象；批次只有一个请求且 id 匹配时按
// 单次应答接受（既没有 result 也没有 error 时同样补成缺失结果，见 completeItem），兼容会拆开
// 单元素批次的服务端；其余一律是批次级错误。
func decodeBatchObject(body []byte, reqs []WireRequest) ([]RawResponse, error) {
	parsed, err := decodeEnvelope(body)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidBatchResponse, err)
	}
	if parsed.response.Error != nil {
		return nil, parsed.response.Error
	}
	if len(reqs) == 1 && parsed.matchesRequest(reqs[0].ID) {
		return []RawResponse{completeItem(parsed.response, reqs[0])}, nil
	}
	return nil, fmt.Errorf("%w: expected a response array for %d requests", ErrInvalidBatchResponse, len(reqs))
}
