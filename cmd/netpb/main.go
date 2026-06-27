package main

import (
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"

	config "github.com/ivknv/netpb/internal/server/config"
	httpserver "github.com/ivknv/netpb/internal/server/http"
	"github.com/lmittmann/tint"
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
	server := httpserver.NewServer(config)

	if err := server.Serve(listener); err != nil {
		logger.Error(fmt.Sprintf("netpb.Server.Serve(): %v\n", err))
		os.Exit(1)
	}
}

func main() {
	serveCmd := flag.NewFlagSet("serve", flag.ExitOnError)
	listenAddress := serveCmd.String("listen", "0.0.0.0", "Address on which to listen for connections")
	port := serveCmd.Int("p", 8080, "Port number for the server")
	sessionDirectory := serveCmd.String("o", ".", "Output directory for storing recorded sessions")

	flag.Usage = func() {
		fmt.Println("netpb is a utility for recording/replaying network traffic")
		fmt.Println("\nAvailable commands:")
		fmt.Println("  serve")
		fmt.Println("  help")
		flag.PrintDefaults()
	}

	flag.Parse()

	if len(os.Args) < 2 {
		flag.Usage()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "serve":
		_ = serveCmd.Parse(os.Args[2:])
		serve(*listenAddress, *port, *sessionDirectory)
	case "help":
		flag.Usage()
		os.Exit(0)
	default:
		fmt.Printf("Unknown command: %s\n", os.Args[1])
		flag.Usage()
		os.Exit(1)
	}
}
