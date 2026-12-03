package release

import (
	"errors"
	"net/http"

	"IM2/internal/apps/File/api/internal/releasefeed"
	"IM2/internal/apps/File/api/svc"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/rest/pathvar"
)

// UpdateHandler 客户端自动更新的更新源入口：/release/update/<文件名> 302 到更新源下的同名文件
// （私有 OSS 模式下为现签短时效预签名 GET URL，公开目录下为对应直链）。
//
// 客户端打包时写死的 publish.url 指向 /release/update（由 APISIX file-api-route 直接转发）而不是 OSS，
// 存储位置只在服务端配置：换 bucket、切私有权限、加 CDN、换云厂商都只改配置，已经装出去的客户端照常更新。
// electron-updater 查询 latest.yml、下载安装包和 .blockmap 都会跟随 302，
// 增量下载只有第一段经过这里，之后的分段请求直接发往跳转后的地址。
func UpdateHandler(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if svcCtx.ReleaseFeed == nil {
			http.Error(w, "更新源尚未配置", http.StatusNotFound)
			return
		}

		// electron-updater 查 latest.yml 时带随机的 noCache 参数防缓存，交由后端在签名前注入，
		// 既能穿透 CDN 缓存，又能保持签名完整；其他参数一律丢弃，免得被拿去拼 OSS 的特殊参数。
		target, err := svcCtx.ReleaseFeed.ResolveFileURL(r.Context(), pathvar.Vars(r)["file"], r.URL.Query().Get("noCache"))
		if err != nil {
			if errors.Is(err, releasefeed.ErrInvalidFileName) {
				http.NotFound(w, r)
				return
			}
			logx.WithContext(r.Context()).Errorf("[Update] 生成更新文件地址失败: %v", err)
			http.Error(w, "暂时无法获取更新文件，请稍后再试", http.StatusServiceUnavailable)
			return
		}

		// 跳转目标随服务端配置及每次预签名变化，不能让客户端或途经的代理缓存这次跳转
		w.Header().Set("Cache-Control", "no-store")
		http.Redirect(w, r, target, http.StatusFound)
	}
}
