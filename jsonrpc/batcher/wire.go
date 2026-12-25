package batcher

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/AloneAtWar/oh-my-rpckit/jsonrpc"
)

// errNilResponse 表示底层传输在没有错误时返回了 nil 应答。
var errNilResponse = errors.New("batcher: node transport returned a nil response for the batch")

// emptyParams 是空参数的线上形式，与 jsonrpc 的单请求信封一致：编码为 [] 而不是省略或 null。
var emptyParams = json.RawMessage("[]")

// batchElement 是请求在批内数组里的线上信封，字段顺序与 jsonrpc 的单请求信封一致。
type batchElement struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      int64           `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

// newItem 为一次参与攒包的尝试构造队列项，记下它生效的上限 lim，并预先算好它的载荷估算上界。
func newItem(req *jsonrpc.NodeRequest, lim limits) *item {
	return &item{req: req, size: estimateSize(req, lim.maxSize), res: make(chan sendResult, 1), lim: lim}
}

// wireVersion 返回请求的线上协议版本：未填写时按 JSON-RPC 2.0。
func wireVersion(version jsonrpc.Version) jsonrpc.Version {
	if version == "" {
		return jsonrpc.Version20
	}
	return version
}

// estimateSize 估算 req 作为批内一个元素编码后的字节数上界：ID 按生效的条数上限取值（位数最多），
// 再加上外层的方括号。编码失败（参数不是合法 JSON）时返回最大整数，让调用方直接透传。
func estimateSize(req *jsonrpc.NodeRequest, maxSize int) int {
	encoded, err := encodeJSON(newBatchElement(req, int64(maxSize)))
	if err != nil {
		return math.MaxInt
	}
	return len(encoded) + 2
}

// newBatchElement 用 req 的方法与原始参数、批内 ID id 构造线上信封。
func newBatchElement(req *jsonrpc.NodeRequest, id int64) batchElement {
	wire := req.Requests[0]
	params := wire.Params
	if len(params) == 0 {
		params = emptyParams
	}
	return batchElement{JSONRPC: string(wireVersion(req.Version)), ID: id, Method: wire.Method, Params: params}
}

// encodeJSON 输出紧凑 JSON 并关闭 HTML 转义：json.RawMessage 原样出现在请求体里，字符串中的 < > &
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

// buildBatchRequest 把 items 合成一个 JSON 数组请求。批内 ID 重新分配为 1..K 并按顺序对应 items：
// 各个请求的原始 ID 可能来自不同的 HTTPClient 或重试而互相重复，不能直接上线；每条请求的原始 Params
// 与协议版本原样嵌入，URL、请求头与节点取自首条（同一分桶内它们必然相同）。请求头取的是首条的副本：
// 批请求交给 next 之后可能被就地改写，不能让首条请求的调用方跟着被改。
func buildBatchRequest(items []*item) (*jsonrpc.NodeRequest, error) {
	first := items[0].req
	elements := make([]batchElement, len(items))
	wire := make([]jsonrpc.WireRequest, len(items))
	for i, it := range items {
		wire[i] = jsonrpc.WireRequest{ID: int64(i + 1), Method: it.req.Requests[0].Method, Params: it.req.Requests[0].Params}
		elements[i] = newBatchElement(it.req, int64(i+1))
	}
	body, err := encodeJSON(elements)
	if err != nil {
		return nil, fmt.Errorf("batcher: encode batch of %d requests: %w", len(items), err)
	}
	return &jsonrpc.NodeRequest{
		Node:      first.Node,
		URL:       first.URL,
		Header:    first.Header.Clone(),
		Body:      body,
		Requests:  wire,
		Operation: jsonrpc.OperationBatch,
		Version:   wireVersion(first.Version),
	}, nil
}

// deliver 把同一个结果交给批内全部请求。
func deliver(items []*item, resp *jsonrpc.NodeResponse, err error) []sendResult {
	results := make([]sendResult, len(items))
	for i := range items {
		results[i] = sendResult{resp: resp, err: err}
	}
	return results
}

// invalidBatch 把原因包成批次级的错误，其 Unwrap 到达 jsonrpc.ErrInvalidBatchResponse。
func invalidBatch(reason error) error {
	return fmt.Errorf("%w: %w", jsonrpc.ErrInvalidBatchResponse, reason)
}

// splitResponse 把一个 K 条请求的批应答拆回各个请求，结果与 items 一一对应：
//   - 底层返回错误或 nil 应答：全部请求得到同一个错误；
//   - 非 2xx 应答：同一个只读应答交给全部请求，由客户端按 HTTP 错误处理；
//   - 2xx 应答：应答体是数组时逐项按批内 ID 对回，是单个对象时按整批失败处理。
func splitResponse(resp *jsonrpc.NodeResponse, err error, items []*item) []sendResult {
	switch {
	case err != nil:
		return deliver(items, nil, err)
	case resp == nil:
		return deliver(items, nil, errNilResponse)
	case resp.StatusCode < 200 || resp.StatusCode > 299:
		return deliver(items, resp, nil)
	}
	body := bytes.TrimSpace(resp.Body)
	if len(body) > 0 && body[0] == '[' {
		return splitArrayResponse(resp, body, items)
	}
	return splitObjectResponse(body, items)
}

// splitArrayResponse 拆分数组形态的批应答：每个元素按批内 ID 对回请求下标，只把 id 换回调用方的原始
// ID。数组为空、含非对象元素、ID 未知、重复或缺失，或不是合法 JSON 时整批失败；没有得到应答的请求
// 得到包装 jsonrpc.ErrNoResult 的错误。
func splitArrayResponse(resp *jsonrpc.NodeResponse, body []byte, items []*item) []sendResult {
	var elements []json.RawMessage
	if err := json.Unmarshal(body, &elements); err != nil {
		return deliver(items, nil, invalidBatch(err))
	}
	if len(elements) == 0 {
		return deliver(items, nil, invalidBatch(errors.New("response array is empty")))
	}
	results := make([]sendResult, len(items))
	filled := make([]bool, len(items))
	for _, element := range elements {
		index, fields, err := locateElement(element, len(items))
		if err != nil {
			return deliver(items, nil, invalidBatch(err))
		}
		if filled[index] {
			return deliver(items, nil, invalidBatch(fmt.Errorf("duplicate response id %d", index+1)))
		}
		results[index], filled[index] = elementResponse(resp, fields, items[index]), true
	}
	for i := range items {
		if !filled[i] {
			results[i] = sendResult{err: missingResult(i, items[i])}
		}
	}
	return results
}

// locateElement 解析一个批应答元素：它必须是 JSON 对象，id（数字或数字文本）必须落在批内 ID 1..count。
func locateElement(element []byte, count int) (int, map[string]json.RawMessage, error) {
	fields, err := decodeObject(element)
	if err != nil {
		return 0, nil, err
	}
	index, ok := elementIndex(fields["id"], count)
	if !ok {
		return 0, nil, errors.New("response element has a missing, malformed or out-of-range id")
	}
	return index, fields, nil
}

// elementIndex 解析批应答元素的原始 id，返回它对应的请求下标；数字 1 与字符串 "1" 都接受。
func elementIndex(raw json.RawMessage, count int) (int, bool) {
	text := strings.TrimSpace(string(raw))
	if strings.HasPrefix(text, `"`) {
		if err := json.Unmarshal([]byte(text), &text); err != nil {
			return 0, false
		}
	}
	id, err := strconv.Atoi(strings.TrimSpace(text))
	if err != nil || id < 1 || id > count {
		return 0, false
	}
	return id - 1, true
}

// decodeObject 把 data 解析成「字段 → 原始 JSON」的映射：data 必须是 JSON 对象，字段的值原样保留。
func decodeObject(data []byte) (map[string]json.RawMessage, error) {
	data = bytes.TrimSpace(data)
	if len(data) == 0 || data[0] != '{' {
		return nil, errors.New("response is not a JSON object")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, err
	}
	return fields, nil
}

// elementResponse 把一个批应答元素组装回交给调用方的 NodeResponse：只把 id 换成原始 ID，其余字段
// （result、error、jsonrpc 与未知字段）原样保留，不解析 result。
func elementResponse(resp *jsonrpc.NodeResponse, fields map[string]json.RawMessage, it *item) sendResult {
	body := rewriteID(fields, it.req.Requests[0].ID)
	return sendResult{resp: &jsonrpc.NodeResponse{StatusCode: resp.StatusCode, Header: resp.Header, Body: body}}
}

// rewriteID 用 fields 重新拼出一个响应对象：键按字典序排列，id 换成原始 ID，其余字段的值原样写回。
func rewriteID(fields map[string]json.RawMessage, id int64) []byte {
	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, key := range slices.Sorted(maps.Keys(fields)) {
		if i > 0 {
			buf.WriteByte(',')
		}
		appendJSONString(&buf, key)
		buf.WriteByte(':')
		if key == "id" {
			buf.WriteString(strconv.FormatInt(id, 10))
			continue
		}
		buf.Write(bytes.TrimSpace(fields[key]))
	}
	buf.WriteByte('}')
	return buf.Bytes()
}

// appendJSONString 把 text 以 JSON 字符串的形式追加到 buf，关闭 HTML 转义。
func appendJSONString(buf *bytes.Buffer, text string) {
	encoder := json.NewEncoder(buf)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(text)
	buf.Truncate(buf.Len() - 1)
}

// missingResult 为批内没有得到应答的请求合成错误，其 Unwrap 到达 jsonrpc.ErrNoResult。
func missingResult(index int, it *item) error {
	return fmt.Errorf("%w: request %d (%s) got no response in batch",
		jsonrpc.ErrNoResult, index+1, it.req.Requests[0].Method)
}

// splitObjectResponse 处理批应答是单个 JSON 对象的情况：JSON-RPC 规定服务端对整批失败以单个响应对象
// 应答，此时带有非 null 的 error 对象，把它交给全部请求；其余情况是非法的批应答。
func splitObjectResponse(body []byte, items []*item) []sendResult {
	fields, err := decodeObject(body)
	if err != nil {
		return deliver(items, nil, invalidBatch(err))
	}
	rawError, hasError := fields["error"]
	if !hasError || isJSONNull(rawError) {
		return deliver(items, nil, invalidBatch(fmt.Errorf("expected a response array for %d requests", len(items))))
	}
	rpcErr := new(jsonrpc.RPCError)
	if err := json.Unmarshal(rawError, rpcErr); err != nil {
		return deliver(items, nil, invalidBatch(fmt.Errorf("invalid error object: %w", err)))
	}
	return deliver(items, nil, rpcErr)
}

// isJSONNull 报告 data 去掉首尾空白后是否是 JSON 字面量 null。
func isJSONNull(data json.RawMessage) bool {
	return bytes.Equal(bytes.TrimSpace(data), []byte("null"))
}
