package resultx

import (
	"io"
	"net/http"
	"strings"

	"github.com/zeromicro/go-zero/rest/httpx"
	"google.golang.org/protobuf/proto"
)

// ParseProto 通用请求解析器
// Content-Type 为 application/x-protobuf → 使用 protobuf 反序列化
// 其他 → 使用 go-zero httpx.Parse 解析（支持 JSON / Form / Query），JSON 兜底
//
// msg 必须同时实现 proto.Message 接口（protobuf 生成的 struct 均满足）
func ParseProto(r *http.Request, msg proto.Message) error {
	// GET 请求参数在 URL（path/query）与 Header 中，没有 Body。
	// 不走 httpx.Parse（其内部无条件调用 ParseJsonBody -> UnmarshalJsonMap(nil, msg)），
	// 避免结构体字段同时存在 form 与 json 的 default tag 时被 json 默认值覆盖已解析的 query 参数。
	if r.Method == http.MethodGet {
		if err := httpx.ParsePath(r, msg); err != nil {
			return err
		}
		if err := httpx.ParseForm(r, msg); err != nil {
			return err
		}
		return httpx.ParseHeaders(r, msg)
	}

	// DELETE 请求可能通过 URL query 或 JSON Body 传参（如 /user/friend/delete）
	if r.Method == http.MethodDelete {
		return httpx.Parse(r, msg)
	}

	if strings.Contains(r.Header.Get("Content-Type"), "application/x-protobuf") {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return err
		}
		defer r.Body.Close()
		return proto.Unmarshal(body, msg)
	}
	// JSON / Form 兜底（go-zero 原生逻辑）
	return httpx.Parse(r, msg)
}
