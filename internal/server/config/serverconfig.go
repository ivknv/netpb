package config

import "log/slog"

type ServerConfig struct {
	// Path to the directory where recorded sessions will be stored
	SessionDirectoryPath string

	// Logger that will be used by the server
	Logger *slog.Logger
}
