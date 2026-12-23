package dbmqapi

import (
	"io/fs"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/gin-gonic/gin"
)

// EmbeddedDashboardPath 内嵌的前端按此路径构建，静态资源使用该路径下的绝对地址。
// 挂载到其他路径时，需以该路径作为 DASHBOARD_BASE_PATH 重新构建（见 build-single-html.sh）
const EmbeddedDashboardPath = "/console/dbmq/ui"

// RegisterAPIs 把接口与前端挂载到已有的路由上。
// 前端从 dashboardPath 的父路径推导接口地址：dashboardPath 为 /x/ui 时，apiPath 必须为 /x/api
func RegisterAPIs(routes gin.IRouter, dashboardPath, apiPath, accessToken string, db interfaces.DB, preHandlers ...gin.HandlerFunc) {
	registerAPIs(routes, dashboardPath, []string{apiPath}, accessToken, newDeps(db), preHandlers...)
}

type name interface {
	BasePath() string
}

type wrapperBasePath struct {
	basePath string
	gin.IRouter
}

func (w *wrapperBasePath) BasePath() string {
	return w.basePath
}

func registerAPIs(routes gin.IRouter, dashboardPath string, apiPaths []string, accessToken string, deps *Deps, preHandlers ...gin.HandlerFunc) {
	if accessToken != "" {
		preHandlers = append(preHandlers, accessTokenMiddleware(accessToken))
	}

	// Dashboard UI（不需要 token，认证由前端 AuthGuard 通过 API 请求判断）
	dashPath := strings.TrimRight(dashboardPath, "/")
	if dashPath == "" {
		panic("dashPath is empty")
	}
	routes.GET(dashPath+"/*filepath", dashboardHandler())

	for _, apiPath := range apiPaths {
		bindAPIs(routes.Group(apiPath), deps, preHandlers)
	}
}

func bindAPIs(routes gin.IRouter, deps *Deps, preHandlers []gin.HandlerFunc) {
	// 替换掉默认前缀: "/dbmq/api/v1/"
	group := &wrapperBasePath{"/dbmq/api/v1/", routes}

	h := &implHandlers{append(slices.Clone(preHandlers), noWriteTimeoutOnDelete)}
	NewHealthAPIWrap(NewHealthAPI(deps), h).BindAll(group)
	NewDashboardAPIWrap(NewDashboardAPI(deps), h).BindAll(group)
	NewTopicAPIWrap(NewTopicAPI(deps), h).BindAll(group)
	NewConsumerAPIWrap(NewConsumerAPI(deps), h).BindAll(group)
	NewConsumerGroupAPIWrap(NewConsumerGroupAPI(deps), h).BindAll(group)
	NewDBMQAPIWrap(NewDBMQAPI(deps), h).BindAll(group)
	NewClusterAPIWrap(NewClusterAPI(deps), h).BindAll(group)
	NewManualAssignmentAPIWrap(NewManualAssignmentAPI(deps), h).BindAll(group)
}

// noWriteTimeoutOnDelete 删除消息很多的 Topic 需要数分钟，不受 http.Server 的 WriteTimeout 限制，否则请求方得不到结果
func noWriteTimeoutOnDelete(c *gin.Context) {
	if c.Request.Method == http.MethodDelete {
		_ = http.NewResponseController(c.Writer).SetWriteDeadline(time.Time{})
	}
}

// dashboardHandler 返回一个 gin.HandlerFunc，用于服务嵌入的 Dashboard 静态文件。
func dashboardHandler() gin.HandlerFunc {
	sub, err := fs.Sub(staticFS, "static/dashboard")
	if err != nil {
		panic("dbmqapi: static/dashboard not embedded, run build-single-html.sh first")
	}
	fileServer := http.FileServer(http.FS(sub))
	return func(c *gin.Context) {
		isFile := func(name string) bool {
			info, err := fs.Stat(sub, name)
			return err == nil && !info.IsDir()
		}
		path := strings.Trim(c.Param("filepath"), "/")
		switch {
		case path != "index.html" && isFile(path):
			c.Request.URL.Path = "/" + path
		case isFile(path + ".html"): // Next.js 静态导出格式，可能同时存在同名目录
			c.Request.URL.Path = "/" + path + ".html"
		default: // 回退到首页（SPA 路由支持）。不能写 index.html：FileServer 会把它重定向到 "./"
			c.Request.URL.Path = "/"
		}
		fileServer.ServeHTTP(c.Writer, c.Request)
	}
}

type implHandlers struct {
	handlers []gin.HandlerFunc
}

func (h *implHandlers) PreHandlers() []gin.HandlerFunc {
	return h.handlers
}
