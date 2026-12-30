package main

import (
	"flag"
	"log"

	"IM2/internal/apps/Llm/rpc/config"
	"IM2/internal/apps/Llm/rpc/llm"
	server "IM2/internal/apps/Llm/rpc/server/llm"
	"IM2/internal/apps/Llm/rpc/svc"
	"IM2/internal/interceptor"
	configparser "IM2/pkg/configParser"
	"IM2/pkg/logger"
	"IM2/pkg/service"

	zservice "github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

var configPath = flag.String("f",
	configparser.DefaultConfigPath("Llm/rpc"),
	"the config file")

func main() {
	flag.Parse()
	var services *svc.ServiceContext
	registerServices := func(c *config.Config) (*zrpc.RpcServer, error) {
		services = svc.NewServiceContext(*c)
		rpcServer := zrpc.MustNewServer(c.RpcServerConf, func(grpcServer *grpc.Server) {
			llm.RegisterLlmServer(grpcServer, server.NewLlmServer(services))

			if c.Mode == zservice.DevMode || c.Mode == zservice.TestMode {
				reflection.Register(grpcServer)
			}
		})
		return rpcServer, nil
	}

	runner := service.NewServiceRunner(
		service.NewRpcService(registerServices,
			service.WithUnaryInterceptors(interceptor.ServerErrorInterceptor)),
		*configPath,
		service.WithName("Llm RPC Service"),
		service.WithHooks(&service.LifecycleHooks{
			BeforeStart: func() error { return services.StartMedia() },
			BeforeStop:  func() error { return services.StopMedia() },
		}),
		service.WithLogger("/var/log/im/llm.rpc.log", logger.LoggerEnvDev),
	)

	if err := runner.Run(); err != nil {
		log.Fatalf("服务启动失败: %v", err)
	}
}
