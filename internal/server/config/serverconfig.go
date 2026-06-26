package config

import "log/slog"

type ServerConfig struct {
	// Path to the directory where recorded playbooks will be stored
	PlaybookDirectoryPath string

	// Logger that will be used by the server
	Logger *slog.Logger
}
