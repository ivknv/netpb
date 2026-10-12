package http

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/ivknv/netpb/internal/server/config"
	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	recordapi "github.com/ivknv/netpb/pkg/api/openapi/record/server"
	replayapi "github.com/ivknv/netpb/pkg/api/openapi/replay/server"
)

type Server struct {
	server http.Server
	logger *slog.Logger

	recordSrv *recordServer
	replaySrv *replayServer
}

func NewServer(config config.ServerConfig) *Server {
	recordSrv := newRecordServer(config.PlaybookDirectoryPath)
	replaySrv := newReplayServer(config.PlaybookDirectoryPath, config.Logger)

	strictRecordHandler := recordapi.NewStrictHandler(recordSrv, nil)
	strictReplayHandler := replayapi.NewStrictHandler(replaySrv, nil)

	mux := http.NewServeMux()

	errorHandler := func(w http.ResponseWriter, r *http.Request, err error) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"message": err.Error(),
			"code":    string(commonapi.ErrBadRequest),
		})
	}

	recordapi.HandlerWithOptions(strictRecordHandler, recordapi.StdHTTPServerOptions{
		ErrorHandlerFunc: errorHandler,
		BaseRouter:       mux,
	})

	replayapi.HandlerWithOptions(strictReplayHandler, replayapi.StdHTTPServerOptions{
		ErrorHandlerFunc: errorHandler,
		BaseRouter:       mux,
	})

	handler := loggingMiddleware(mux, config.Logger)

	server := Server{
		server:    http.Server{Handler: handler},
		logger:    config.Logger,
		recordSrv: recordSrv,
		replaySrv: replaySrv,
	}

	server.server.Protocols = new(http.Protocols)
	server.server.Protocols.SetHTTP1(true)
	server.server.Protocols.SetUnencryptedHTTP2(true)

	return &server
}

func (s *Server) Serve(listener net.Listener) error {
	return s.server.Serve(listener)
}

func (s *Server) Shutdown(ctx context.Context) error {
	defer func() {
		s.logger.Debug("Shut down the server")
	}()
	s.logger.Debug("Shutting down the server")

	return s.server.Shutdown(ctx)
}

func (s *Server) Close() error {
	firstErr := s.server.Close()

	if err := s.recordSrv.Close(); err != nil && firstErr == nil {
		firstErr = err
	}

	if err := s.replaySrv.Close(); err != nil && firstErr == nil {
		firstErr = err
	}

	return firstErr
}

type statusRecorder struct {
	http.ResponseWriter
	statusCode   int
	errorMessage []byte
}

func (w *statusRecorder) WriteHeader(statusCode int) {
	w.statusCode = statusCode
	w.ResponseWriter.WriteHeader(statusCode)
}

func (w *statusRecorder) Write(buf []byte) (int, error) {
	if w.statusCode >= 400 {
		w.errorMessage = append(w.errorMessage, buf...)
	}

	return w.ResponseWriter.Write(buf)
}

func (w *statusRecorder) Flush() {
	w.ResponseWriter.(http.Flusher).Flush()
}

func loggingMiddleware(next http.Handler, logger *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		startTime := time.Now()
		logger.Info(
			"request",
			"proto", r.Proto,
			"method", r.Method,
			"path", r.URL.Path,
			"query", r.URL.RawQuery,
		)

		middlewareWriter := &statusRecorder{ResponseWriter: w, statusCode: 0}
		next.ServeHTTP(middlewareWriter, r)

		duration := time.Since(startTime)

		if middlewareWriter.statusCode >= 500 {
			logger.Error(
				"response",
				"proto", r.Proto,
				"method", r.Method,
				"path", r.URL.Path,
				"query", r.URL.RawQuery,
				"status", middlewareWriter.statusCode,
				"body", string(middlewareWriter.errorMessage),
				"duration", fmt.Sprintf("%dms", duration.Abs().Milliseconds()),
			)
		} else if middlewareWriter.statusCode >= 400 {
			logger.Warn(
				"response",
				"proto", r.Proto,
				"method", r.Method,
				"path", r.URL.Path,
				"query", r.URL.RawQuery,
				"status", middlewareWriter.statusCode,
				"body", string(middlewareWriter.errorMessage),
				"duration", fmt.Sprintf("%dms", duration.Abs().Milliseconds()),
			)
		} else {
			logger.Info(
				"response",
				"proto", r.Proto,
				"method", r.Method,
				"path", r.URL.Path,
				"query", r.URL.RawQuery,
				"status", middlewareWriter.statusCode,
				"duration", fmt.Sprintf("%dms", duration.Abs().Milliseconds()),
			)
		}
	})
}
