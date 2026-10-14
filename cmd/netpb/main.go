package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"

	config "github.com/ivknv/netpb/internal/server/config"
	httpserver "github.com/ivknv/netpb/internal/server/http"
	"github.com/ivknv/netpb/internal/sessionstore"
	"github.com/lmittmann/tint"

	"github.com/urfave/cli/v3"
)

func serve(listenAddress string, port int, outputDir string) {
	logger := slog.New(tint.NewHandler(os.Stderr, &tint.Options{})).With("service", "http/server")
	logger.Info("Starting the server", "host", listenAddress, "port", port, "sessionDirectory", outputDir)

	listener, err := net.Listen("tcp", fmt.Sprintf("%s:%d", listenAddress, port))
	if err != nil {
		fmt.Printf("net.Listen(): %v\n", err)
		logger.Error(fmt.Sprintf("net.Listen(): %v\n", err))
		os.Exit(1)
	}

	config := config.ServerConfig{
		PlaybookDirectoryPath: outputDir,
		Logger:                logger,
	}
	sessionStore := sessionstore.NewSessionStore()
	server := httpserver.NewServer(sessionStore, config)

	if err := server.Serve(listener); err != nil {
		logger.Error(fmt.Sprintf("netpb.Server.Serve(): %v\n", err))
		_ = sessionStore.Close()
		os.Exit(1)
	}
}

func main() {
	cmd := &cli.Command{
		Commands: []*cli.Command{
			{
				Name:  "serve",
				Usage: "Run a netpb HTTP server",
				Flags: []cli.Flag{
					&cli.StringFlag{
						Name:    "listen",
						Aliases: []string{"l"},
						Value:   "0.0.0.0",
						Usage:   "Address on which to listen for connections",
					},
					&cli.Int16Flag{
						Name:    "port",
						Aliases: []string{"p"},
						Value:   8080,
						Usage:   "Port number for the server",
					},
					&cli.StringFlag{
						Name:    "output",
						Aliases: []string{"o"},
						Value:   ".",
						Usage:   "Directory where all the playbooks will be stored and loaded from",
					},
				},
				Action: func(ctx context.Context, cmd *cli.Command) error {
					serve(cmd.String("listen"), int(cmd.Int16("port")), cmd.String("output"))
					return nil
				},
			},
		},
	}

	if err := cmd.Run(context.Background(), os.Args); err != nil {
		panic(err)
	}
}
