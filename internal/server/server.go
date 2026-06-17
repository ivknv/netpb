package server

import (
	"context"
	"log/slog"

	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/logging"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/recovery"
	recordpb "github.com/ivknv/netpb/pkg/api/record/v1"
	replaypb "github.com/ivknv/netpb/pkg/api/replay/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/local"
	"google.golang.org/grpc/reflection"

	"google.golang.org/grpc/health"
	healthgrpc "google.golang.org/grpc/health/grpc_health_v1"
)

// This is just an adapter for grpc-middleware
func interceptorLogger(l *slog.Logger) logging.Logger {
	return logging.LoggerFunc(func(ctx context.Context, lvl logging.Level, msg string, fields ...any) {
		l.Log(ctx, slog.Level(lvl), msg, fields...)
	})
}

func NewServer(config ServerConfig) *grpc.Server {
	creds := local.NewCredentials()

	server := grpc.NewServer(
		grpc.Creds(creds),
		grpc.ChainUnaryInterceptor(
			recovery.UnaryServerInterceptor(),
			logging.UnaryServerInterceptor(interceptorLogger(config.Logger)),
		),
		grpc.ChainStreamInterceptor(
			recovery.StreamServerInterceptor(),
			logging.StreamServerInterceptor(interceptorLogger(config.Logger)),
		),
	)

	recordpb.RegisterRecordServiceServer(server, newRecordServer(config.SessionDirectoryPath))
	replaypb.RegisterReplayServiceServer(
		server,
		newReplayServer(config.SessionDirectoryPath, config.Logger),
	)

	healthgrpc.RegisterHealthServer(server, health.NewServer())
	reflection.Register(server)

	return server
}
