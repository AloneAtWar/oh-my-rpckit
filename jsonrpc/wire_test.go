package jsonrpc

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestEncodeParamsNormalizesEmptyAndKeepsRawVerbatim(t *testing.T) {
	type point struct {
		X int `json:"x"`
	}
	var nilSlice []any
	var nilMap map[string]any
	var nilPtr *point
	tests := []struct {
		name   string
		params any
		want   string
	}{
		{"nil interface", nil, "[]"},
		{"typed nil raw message", json.RawMessage(nil), "[]"},
		{"blank raw message", json.RawMessage("  \t"), "[]"},
		{"raw null", json.RawMessage("null"), "[]"},
		{"nil slice", nilSlice, "[]"},
		{"nil map", nilMap, "[]"},
		{"nil pointer", nilPtr, "[]"},
		{"empty positional", []any{}, "[]"},
		{"positional", []any{1, "0x1"}, `[1,"0x1"]`},
		{"object", point{X: 1}, `{"x":1}`},
		// 原始参数只去掉首尾空白、校验合法性，内容一字不改；token 之间的空白由编码请求体时压实。
		{"raw kept as is", json.RawMessage(" [ {\"a\" : \"<b>&\"} , 2 ] "), `[ {"a" : "<b>&"} , 2 ]`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := encodeParams("eth_call", tt.params)
			if err != nil {
				t.Fatalf("encodeParams(%v): %v", tt.params, err)
			}
			if string(got) != tt.want {
				t.Fatalf("encodeParams(%v) = %s, want %s", tt.params, got, tt.want)
			}
		})
	}
}

func TestEncodeParamsRejectsInvalidRawWithoutEchoingIt(t *testing.T) {
	raw := json.RawMessage(`{"secret":"s3cr3t"`)
	if _, err := encodeParams("eth_call", raw); err == nil {
		t.Fatal("invalid raw params must be rejected before any request is sent")
	}
	if _, err := encodeParams("eth_call", json.RawMessage(`{"secret":"s3cr3t"`)); err == nil || strings.Contains(err.Error(), "s3cr3t") {
		t.Fatalf("err = %v, want an error that does not echo the params", err)
	}
	if _, err := encodeParams("eth_call", make(chan int)); err == nil {
		t.Fatal("params that cannot be marshaled must be rejected")
	}
}

func TestEncodeRequestsSingleObjectAndBatchArray(t *testing.T) {
	one := []WireRequest{{ID: 7, Method: "eth_blockNumber"}}
	body, err := encodeRequests(Version20, one)
	if err != nil {
		t.Fatalf("encodeRequests: %v", err)
	}
	if want := `{"jsonrpc":"2.0","id":7,"method":"eth_blockNumber","params":[]}`; string(body) != want {
		t.Fatalf("single request body = %s, want %s", body, want)
	}

	two := []WireRequest{{ID: 1, Method: "a", Params: json.RawMessage("[1]")}, {ID: 2, Method: "b"}}
	body, err = encodeRequests(Version20, two)
	if err != nil {
		t.Fatalf("encodeRequests: %v", err)
	}
	want := `[{"jsonrpc":"2.0","id":1,"method":"a","params":[1]},{"jsonrpc":"2.0","id":2,"method":"b","params":[]}]`
	if string(body) != want {
		t.Fatalf("batch request body = %s, want %s", body, want)
	}

	body, err = encodeRequests(Version10, one)
	if err != nil {
		t.Fatalf("encodeRequests: %v", err)
	}
	if want := `{"jsonrpc":"1.0","id":7,"method":"eth_blockNumber","params":[]}`; string(body) != want {
		t.Fatalf("JSON-RPC 1.0 request body = %s, want %s", body, want)
	}
}

func TestDecodeEnvelopeDistinguishesNullFromMissingResult(t *testing.T) {
	tests := []struct {
		name      string
		body      string
		hasResult bool
		isNull    bool
		wantError bool
	}{
		{"explicit null result", `{"jsonrpc":"2.0","id":1,"result":null}`, true, true, false},
		{"missing result", `{"jsonrpc":"2.0","id":1}`, false, false, false},
		{"number result", `{"jsonrpc":"2.0","id":1,"result":0}`, true, false, false},
		{"empty object result", `{"jsonrpc":"2.0","id":1,"result":{}}`, true, false, false},
		{"error null", `{"jsonrpc":"2.0","id":1,"result":null,"error":null}`, true, true, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parsed, err := decodeEnvelope([]byte(tt.body))
			if tt.wantError {
				if !errors.Is(err, ErrMalformedResponse) {
					t.Fatalf("decodeEnvelope(%s) error = %v, want ErrMalformedResponse", tt.body, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("decodeEnvelope(%s): %v", tt.body, err)
			}
			if parsed.response.HasResult != tt.hasResult || parsed.response.IsNull() != tt.isNull || parsed.response.Error != nil {
				t.Fatalf("response = %+v, want HasResult=%t IsNull=%t Error=nil", parsed.response, tt.hasResult, tt.isNull)
			}
		})
	}
}

func TestDecodeEnvelopeRejectsMalformedBodies(t *testing.T) {
	bodies := []string{
		"",
		"   ",
		"null",
		"[]",
		"42",
		`{"result":1} trailing`,
		`{"result":`,
		`{"id":1,"error":"boom"}`,
		`{"id":1,"error":{"code":"abc","message":{"nested":true}}}`,
	}
	for _, body := range bodies {
		parsed, err := decodeEnvelope([]byte(body))
		if !errors.Is(err, ErrMalformedResponse) || parsed != nil {
			t.Errorf("decodeEnvelope(%q) = (%v, %v), want ErrMalformedResponse", body, parsed, err)
		}
	}
}

func TestDecodeEnvelopeKeepsResultBytesVerbatim(t *testing.T) {
	// result 里的空白、Unicode 转义与键顺序原样保留，调用方拿到的是服务端发出的字节。
	body := `{"jsonrpc":"2.0","id":1,"result":{"z": 1, "a": "\u00e9<>"}}`
	parsed, err := decodeEnvelope([]byte(body))
	if err != nil {
		t.Fatalf("decodeEnvelope: %v", err)
	}
	if want := `{"z": 1, "a": "\u00e9<>"}`; string(parsed.response.Result) != want {
		t.Fatalf("Result = %s, want the verbatim bytes %s", parsed.response.Result, want)
	}
}

func TestRPCErrorUnmarshalKeepsCodeMessageAndData(t *testing.T) {
	tests := []struct {
		name string
		body string
		code int
	}{
		{"integer code", `{"code":-32601,"message":"Method not found","data":"0x1"}`, -32601},
		{"quoted numeric code", `{"code":"-5","message":"Invalid address or key"}`, -5},
		{"float code with integral value", `{"code":-32000.0,"message":"server error"}`, -32000},
		{"null data", `{"code":-32000,"message":"reverted","data":null}`, -32000},
		{"non numeric code stays zero", `{"code":"E_OK","message":"odd"}`, 0},
		{"missing code", `{"message":"no code"}`, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var rpcErr RPCError
			if err := json.Unmarshal([]byte(tt.body), &rpcErr); err != nil {
				t.Fatalf("unmarshal %s: %v", tt.body, err)
			}
			if rpcErr.Code != tt.code {
				t.Errorf("Code = %d, want %d", rpcErr.Code, tt.code)
			}
			if tt.name == "integer code" && (rpcErr.Message != "Method not found" || string(rpcErr.Data) != `"0x1"`) {
				t.Errorf("Message = %q Data = %s, want them preserved verbatim", rpcErr.Message, rpcErr.Data)
			}
			if tt.name == "null data" && rpcErr.Data != nil {
				t.Errorf("Data = %s, want nil for a JSON null", rpcErr.Data)
			}
		})
	}
}

func TestRawResponseUnmarshalJSON(t *testing.T) {
	var response RawResponse
	if err := json.Unmarshal([]byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"invalid params"}}`), &response); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if response.HasResult || response.Error == nil || response.Error.Code != -32602 {
		t.Fatalf("response = %+v, want an error object and no result", response)
	}
	if err := json.Unmarshal([]byte(`[1]`), &response); !errors.Is(err, ErrMalformedResponse) {
		t.Fatalf("unmarshal array error = %v, want ErrMalformedResponse", err)
	}
}

func TestEnvelopeMatchesRequestAcceptsOnlyCorrelatableResponses(t *testing.T) {
	tests := []struct {
		name string
		body string
		want bool
	}{
		{"numeric id", `{"jsonrpc":"2.0","id":7,"result":1}`, true},
		{"numeric id as string", `{"jsonrpc":"2.0","id":"7","result":1}`, true},
		{"null id with error", `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid Request"}}`, true},
		{"missing id with error", `{"error":{"code":-32700,"message":"Parse error"}}`, true},
		{"foreign numeric id", `{"jsonrpc":"2.0","id":8,"result":1}`, false},
		{"foreign string id", `{"jsonrpc":"2.0","id":"8","result":1}`, false},
		{"null id without error", `{"jsonrpc":"2.0","id":null,"result":1}`, false},
		{"missing id without error", `{"result":1}`, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parsed, err := decodeEnvelope([]byte(tt.body))
			if err != nil {
				t.Fatalf("decodeEnvelope(%s): %v", tt.body, err)
			}
			if got := parsed.matchesRequest(7); got != tt.want {
				t.Fatalf("matchesRequest(7) = %t, want %t", got, tt.want)
			}
		})
	}
}

func TestDecodeBatchCorrelatesResponsesByRequestOrder(t *testing.T) {
	reqs := []WireRequest{{ID: 1, Method: "a"}, {ID: 2, Method: "b"}, {ID: 3, Method: "c"}}

	// 乱序且全部到齐：按 id 对回请求顺序。
	body := `[{"id":3,"result":"c"},{"id":1,"result":"a"},{"id":2,"result":"b"}]`
	responses, err := decodeBatch([]byte(body), reqs)
	if err != nil {
		t.Fatalf("decodeBatch: %v", err)
	}
	for i, want := range []string{`"a"`, `"b"`, `"c"`} {
		if responses[i].Error != nil || string(responses[i].Result) != want {
			t.Fatalf("responses[%d] = %+v, want result %s", i, responses[i], want)
		}
	}

	// 缺响应的请求在该下标得到解包到 ErrNoResult 的错误项，其余不受影响。
	body = `[{"id":3,"result":"c"},{"id":1,"result":"a"}]`
	responses, err = decodeBatch([]byte(body), reqs)
	if err != nil {
		t.Fatalf("decodeBatch: %v", err)
	}
	if string(responses[0].Result) != `"a"` || string(responses[2].Result) != `"c"` {
		t.Fatalf("present responses = %+v, want a and c", responses)
	}
	if missing := responses[1].Error; missing == nil || !errors.Is(missing, ErrNoResult) {
		t.Fatalf("missing response error = %v, want one wrapping ErrNoResult", missing)
	}

	// 单项错误对象原样留在响应项里，不升级为整批错误。
	body = `[{"id":1,"error":{"code":-32601,"message":"Method not found"}},{"id":2,"result":"b"},{"id":3,"result":"c"}]`
	responses, err = decodeBatch([]byte(body), reqs)
	if err != nil || responses[0].Error == nil || responses[0].Error.Code != -32601 || responses[1].Error != nil {
		t.Fatalf("responses = %+v, err = %v, want the item error kept on its own item", responses, err)
	}
}

func TestDecodeBatchReturnsBatchLevelErrors(t *testing.T) {
	reqs := []WireRequest{{ID: 1, Method: "a"}, {ID: 2, Method: "b"}}
	tests := []struct {
		name string
		body string
	}{
		{"empty array", `[]`},
		{"not json", `<html>502</html>`},
		{"number", `42`},
		{"element is not an object", `[{"id":1,"result":1},"x"]`},
		{"element has malformed error", `[{"id":1,"error":"x"}]`},
		{"duplicate id", `[{"id":1,"result":1},{"id":1,"result":2},{"id":2,"result":2}]`},
		{"unknown id", `[{"id":9,"result":1},{"id":1,"result":1},{"id":2,"result":2}]`},
		{"element without id", `[{"result":1},{"id":2,"result":2}]`},
		{"single object success for two requests", `{"id":1,"result":1}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			responses, err := decodeBatch([]byte(tt.body), reqs)
			if !errors.Is(err, ErrInvalidBatchResponse) || responses != nil {
				t.Fatalf("decodeBatch(%s) = (%v, %v), want ErrInvalidBatchResponse", tt.body, responses, err)
			}
		})
	}
}

func TestDecodeBatchAcceptsSingleObjectResponses(t *testing.T) {
	// JSON-RPC 规定整批失败时以单个响应对象应答：错误对象作为批次级错误返回。
	reqs := []WireRequest{{ID: 1, Method: "a"}, {ID: 2, Method: "b"}}
	responses, err := decodeBatch([]byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid Request"}}`), reqs)
	if responses != nil || errors.Is(err, ErrInvalidBatchResponse) {
		t.Fatalf("decodeBatch = (%v, %v), want the embedded error object", responses, err)
	}
	var rpcErr *RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != -32600 {
		t.Fatalf("batch error = %v, want the *RPCError with code -32600", err)
	}

	// 个别服务端会拆开单元素批次：只有一个请求且 id 匹配时按单次应答接受。
	single := []WireRequest{{ID: 5, Method: "a"}}
	responses, err = decodeBatch([]byte(`{"jsonrpc":"2.0","id":5,"result":"ok"}`), single)
	if err != nil || len(responses) != 1 || string(responses[0].Result) != `"ok"` {
		t.Fatalf("decodeBatch = (%+v, %v), want the unwrapped single response", responses, err)
	}
}

// 应答里有 id、却既没有 result 也没有 error 的项不是成功：补成包装 ErrNoResult 的错误项，与单次应答
// 和批次中缺失的应答同一口径。
func TestDecodeBatchTreatsAnItemWithoutResultOrErrorAsMissingResult(t *testing.T) {
	reqs := []WireRequest{{ID: 1, Method: "a"}, {ID: 2, Method: "b"}}
	responses, err := decodeBatch([]byte(`[{"jsonrpc":"2.0","id":2,"result":"ok"},{"jsonrpc":"2.0","id":1}]`), reqs)
	if err != nil || len(responses) != 2 {
		t.Fatalf("decodeBatch = (%+v, %v)", responses, err)
	}
	if responses[0].Error == nil || !errors.Is(responses[0].Error, ErrNoResult) || responses[0].HasResult {
		t.Fatalf("resultless item = %+v, want an item error wrapping ErrNoResult", responses[0])
	}
	if responses[1].Error != nil || string(responses[1].Result) != `"ok"` {
		t.Fatalf("healthy item = %+v, want it untouched", responses[1])
	}
	// 单元素批次得到单个对象时同样处理。
	single := []WireRequest{{ID: 1, Method: "a"}}
	responses, err = decodeBatch([]byte(`{"jsonrpc":"2.0","id":1}`), single)
	if err != nil || len(responses) != 1 || responses[0].Error == nil || !errors.Is(responses[0].Error, ErrNoResult) {
		t.Fatalf("decodeBatch = (%+v, %v), want the unwrapped resultless response as a missing result", responses, err)
	}
}

func TestWireRequestsKeepRawParamsBytesAcrossEncode(t *testing.T) {
	// 端到端确认零重序列化：原始参数的值一字不改（含尖括号与 &，不做 HTML 转义），
	// 编码请求体时只压实 token 之间的空白，不经过 any 重新序列化。
	raw := json.RawMessage(`[ { "from": "<a>&" } , 2 ]`)
	encoded, err := encodeParams("eth_call", raw)
	if err != nil {
		t.Fatalf("encodeParams: %v", err)
	}
	body, err := encodeRequests(Version20, []WireRequest{{ID: 1, Method: "eth_call", Params: encoded}})
	if err != nil {
		t.Fatalf("encodeRequests: %v", err)
	}
	if want := `{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"from":"<a>&"},2]}`; string(body) != want {
		t.Fatalf("request body = %s, want %s", body, want)
	}
}
