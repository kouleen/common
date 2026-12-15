package bootstrap

import (
	"crypto/tls"
	"crypto/x509"
	"log"
	"net"
	"os"
	"strings"
	"time"

	"github.com/cloudwego/kitex/pkg/endpoint"
	"github.com/cloudwego/kitex/pkg/rpcinfo"
	"github.com/cloudwego/kitex/pkg/transmeta"
	"github.com/cloudwego/kitex/server"
	etcd "github.com/kitex-contrib/registry-etcd"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// ServerOption 启动器选项
type ServerOption func(*serverConfig)

type serverConfig struct {
	middlewares []endpoint.Middleware
	extraOpts   []server.Option
}

// WithServerMiddleware 挂载服务端中间件（可多次调用）
func WithServerMiddleware(mw ...endpoint.Middleware) ServerOption {
	return func(c *serverConfig) {
		c.middlewares = append(c.middlewares, mw...)
	}
}

// WithServerOption 透传额外的 kitex bootstrap.Option
func WithServerOption(opts ...server.Option) ServerOption {
	return func(c *serverConfig) {
		c.extraOpts = append(c.extraOpts, opts...)
	}
}

// Options 构建公共的 server.Option 列表。
// 适合想自己控制 NewServer 调用时机的场景。
func Options(serviceName string, opts ...ServerOption) []server.Option {
	c := &serverConfig{}
	for _, o := range opts {
		o(c)
	}

	if os.Getenv("ADDRESS") == "" {
		log.Fatal("ADDRESS is empty")
	}

	r, err := etcd.NewEtcdRegistry(etcdEndpoints(), etcdOpts()...)
	if err != nil {
		log.Fatalf("etcd registry init failed: %v", err)
	}

	addr, err := net.ResolveTCPAddr("tcp", os.Getenv("ADDRESS"))
	if err != nil {
		log.Fatalf("resolve addr failed: %v", err)
	}

	serverOpts := []server.Option{
		server.WithServerBasicInfo(&rpcinfo.EndpointBasicInfo{
			ServiceName: serviceName,
		}),
		server.WithMetaHandler(transmeta.ServerTTHeaderHandler),
		server.WithRegistry(r),
		server.WithServiceAddr(addr),
	}
	for _, mw := range c.middlewares {
		serverOpts = append(serverOpts, server.WithMiddleware(mw))
	}
	serverOpts = append(serverOpts, c.extraOpts...)

	return serverOpts
}

// etcdEndpoints 解析 ETCD_ENDPOINTS（逗号分隔），未配置时回退到 etcd:2379。
func etcdEndpoints() []string {
	if os.Getenv("ETCD_ENDPOINTS") == "" {
		if err := os.Setenv("ETCD_ENDPOINTS", "etcd:2379"); err != nil {
			log.Fatal(err)
		}
	}
	var endpoints []string
	for _, s := range strings.Split(os.Getenv("ETCD_ENDPOINTS"), ",") {
		s = strings.TrimSpace(s)
		if s != "" {
			endpoints = append(endpoints, s)
		}
	}
	return endpoints
}

// NewEtcdClient 使用与服务注册/发现一致的环境变量（ETCD_ENDPOINTS、鉴权、TLS）
// 创建原生 etcd 客户端，供选主、分布式锁、配置存储等场景复用。
func NewEtcdClient() (*clientv3.Client, error) {
	cfg := &etcd.Config{
		EtcdConfig: &clientv3.Config{
			Endpoints:   etcdEndpoints(),
			DialTimeout: 5 * time.Second,
		},
	}
	for _, opt := range etcdOpts() {
		opt(cfg)
	}
	return clientv3.New(*cfg.EtcdConfig)
}

// etcdOpts 汇总 etcd 客户端选项（鉴权 + TLS），server 注册与 client 解析共用。
func etcdOpts() []etcd.Option {
	opts := etcdAuthOpts()
	if o := etcdTLSOpt(); o != nil {
		opts = append(opts, o)
	}
	return opts
}

// etcdAuthOpts 返回 etcd 鉴权选项：
// ETCD_USERNAME、ETCD_PASSWORD 同时非空时启用用户名密码鉴权；
// 都为空时走匿名连接（对端未开启鉴权）；只配其中一个直接报错，避免静默降级成匿名。
func etcdAuthOpts() []etcd.Option {
	username, password := os.Getenv("ETCD_USERNAME"), os.Getenv("ETCD_PASSWORD")
	switch {
	case username == "" && password == "":
		return nil
	case username == "" || password == "":
		log.Fatal("ETCD_USERNAME and ETCD_PASSWORD must be set together")
	}
	return []etcd.Option{etcd.WithAuthOpt(username, password)}
}

// etcdTLSOpt 按环境变量构建 etcd TLS 选项：
//   - ETCD_TLS_CA：CA 证书路径，用于校验服务端；为空则用系统根证书
//   - ETCD_TLS_CERT / ETCD_TLS_KEY：客户端证书与私钥路径，成对配置即启用 mTLS
//   - ETCD_TLS_SERVER_NAME：可选，覆盖证书校验使用的域名（endpoint 是 IP 时用）
//
// CA、CERT、KEY 全为空时返回 nil，走明文连接。
// 不复用 registry-etcd 的 WithTLSOpt，因为它强制要求客户端证书，单向上 TLS 会静默跳过。
func etcdTLSOpt() etcd.Option {
	caFile := os.Getenv("ETCD_TLS_CA")
	certFile := os.Getenv("ETCD_TLS_CERT")
	keyFile := os.Getenv("ETCD_TLS_KEY")

	if caFile == "" && certFile == "" && keyFile == "" {
		return nil
	}
	if (certFile == "") != (keyFile == "") {
		log.Fatal("ETCD_TLS_CERT and ETCD_TLS_KEY must be set together")
	}

	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: os.Getenv("ETCD_TLS_SERVER_NAME"),
	}
	if caFile != "" {
		caPEM, err := os.ReadFile(caFile)
		if err != nil {
			log.Fatalf("read etcd tls ca failed: %v", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			log.Fatalf("parse etcd tls ca failed: %s", caFile)
		}
		tlsCfg.RootCAs = pool
	}
	if certFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			log.Fatalf("load etcd tls cert failed: %v", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	return func(cfg *etcd.Config) {
		cfg.EtcdConfig.TLS = tlsCfg
	}
}

// Run 启动 Kitex RPC 服务，自动管理RabbitMQ生命周期
//
//	newServer: 闭包，接收公共选项，内部调用 IDL 生成的 NewServer。
func Run(serviceName string, newServer func(...server.Option) server.Server, opts ...ServerOption) {
	SetCurrentServiceName(serviceName)
	svr := newServer(Options(serviceName, opts...)...)
	log.Printf("kitex service [%s] running", serviceName)
	if err := svr.Run(); err != nil {
		log.Fatalf("kitex server run error: %v", err)
	}
}
