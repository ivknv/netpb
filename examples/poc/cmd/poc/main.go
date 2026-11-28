package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/ivknv/netpb/examples/poc/kvstore"
	httprecord "github.com/ivknv/netpb/pkg/client/record/http"
	httpreplay "github.com/ivknv/netpb/pkg/client/replay/http"
	sqlitestore "github.com/ivknv/netpb/pkg/playbookstore/sqlite"
	"github.com/ivknv/netpb/pkg/replay"
	httpserver "github.com/ivknv/netpb/pkg/server/http"
	"github.com/ivknv/netpb/pkg/sessionstore"
	"github.com/ivknv/netpb/pkg/types"
	"github.com/lmittmann/tint"
	"github.com/urfave/cli/v3"
)

// worker is a function that runs a synthetic workload that interacts with a
// key-value store (kv). Every call to the store can be intercepted because
// it's an interface. kv can record, replay or simply pass the calls through,
// depending on the implementation.
//
// The actual workload involves just setting a couple of key-value pairs and
// getting their values back many times in a loop with configured number of
// iterations. If the values don't match the expectation, the function panics,
// this could happen if replay didn't work correctly.
func worker(id int, kv kvstore.KVStoreService, iterationCount uint, logger *slog.Logger) {
	kv = kvstore.NewLoggingKVStore(kv, fmt.Sprintf("worker-%d", id), logger)

	k1 := fmt.Sprintf("worker-%d-state", id)
	k2 := fmt.Sprintf("worker-%d-result", id)

	verifyValue := func(k, v string) {
		newV, err := kv.GetValue(k)
		if err != nil {
			panic(err)
		}
		if newV != v {
			panic(fmt.Errorf("unexpected value for %v: got %q, expected %q", k, newV, v))
		}
	}
	setAndVerifyValue := func(k, v string) {
		if err := kv.SetValue(k, v); err != nil {
			panic(err)
		}

		verifyValue(k, v)
	}

	for range iterationCount {
		setAndVerifyValue(k1, "starting")
		setAndVerifyValue(k1, "active")
		setAndVerifyValue(k2, fmt.Sprintf("%d", id+42))
		setAndVerifyValue(k1, "finished")

		if err := kv.DeleteValue(k1); err != nil {
			panic(err)
		}

		if err := kv.DeleteValue(k2); err != nil {
			panic(err)
		}
	}

	// NOTE: try moving this call higher up - you'll get a deadlock during replay.
	// It's not a bug but a fundamental limitation of the replay engine design,
	// not all concurrent traffic is replayable, at least not without
	// additional annotation.
	//
	// For example, you could add a unique deterministic identifier to the call
	// when recording and replaying. Something like this would work fine:
	//
	// verifyValue(fmt.Sprintf("shared-key-%d", id), "")
	//
	// We could also use a unique sender role (see [types.Sender]) per worker,
	// that would eliminate the problem as well, but we still have pass that
	// to the netpb server somehow.
	//
	// We don't bother doing things like that here for simplicity's sake.
	//
	// As a rule of thumb, independent workers should be somehow annotated to
	// avoid risk of deadlock.
	verifyValue("shared-key", "1234")
}

// runWorkload runs a synthetic workload without recording or replaying anything.
func runWorkload(kv kvstore.KVStoreService, opts globalOptions) error {
	opts.Logger.Info(
		"Running a synthetic workload for a demo without either recording/replaying",
		"iterationCount", opts.IterationCount,
		"workerCount", opts.WorkerCount,
		"requestDelay", opts.RequestDelay,
	)

	wg := sync.WaitGroup{}
	defer wg.Wait()

	for id := range int(opts.WorkerCount) {
		wg.Go(func() { worker(id+1, kv, opts.IterationCount, opts.Logger) })
	}

	wg.Wait()
	opts.Logger.Info(
		"Finished running the synthetic workload",
		"iterationCount", opts.IterationCount,
		"workerCount", opts.WorkerCount,
		"requestDelay", opts.RequestDelay,
	)

	return nil
}

// runRecord runs the synthetic workload and records it.
func runRecord(outputDir string, playbookName string, chunkSize uint, opts globalOptions) error {
	opts.Logger.Info(
		"Recording a synthetic workload for a demo",
		"iterationCount", opts.IterationCount,
		"workerCount", opts.WorkerCount,
		"requestDelay", opts.RequestDelay,
		"enableServerLogging", opts.EnableServerLogging,
		"outputDir", outputDir,
		"playbookName", playbookName,
	)

	serverWg := sync.WaitGroup{}
	defer serverWg.Wait()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	listener, err := net.Listen("tcp", "127.0.0.1:0") //nolint:noctx
	if err != nil {
		return err
	}

	serverWg.Go(func() { _ = runServer(ctx, listener, outputDir, opts) })

	httpClient := &http.Client{}
	client := httprecord.NewHTTPRecordClient("http://"+listener.Addr().String(), httpClient)

	sessionKey := types.RecordSessionKey("demo-session")

	maxTries := 5000
	for i := range maxTries {
		err := client.StartSession(
			context.Background(),
			sessionKey,
			types.PlaybookName(playbookName),
			int(chunkSize),
		)
		if errors.Is(err, syscall.ECONNREFUSED) {
			if i + 1 == maxTries {
				return err
			}

			time.Sleep(1 * time.Millisecond)
			continue
		}

		if err != nil {
			return err
		}
		break
	}

	kv := kvstore.NewKVStoreService(opts.RequestDelay)
	_ = kv.SetValue("shared-key", "1234")

	clientPeer := types.PeerName("kv-client")
	serverPeer := types.PeerName("kv-server")
	rkv := kvstore.NewRecordingKVStoreService(kv, clientPeer, serverPeer, client, sessionKey)

	wg := sync.WaitGroup{}
	defer wg.Wait()

	for id := range int(opts.WorkerCount) {
		wg.Go(func() { worker(id+1, rkv, opts.IterationCount, opts.Logger) })
	}

	wg.Wait()
	if err := client.SavePlaybook(context.Background(), sessionKey); err != nil {
		return err
	}

	opts.Logger.Info(
		"Recording finished",
		"iterationCount", opts.IterationCount,
		"workerCount", opts.WorkerCount,
		"requestDelay", opts.RequestDelay,
		"enableServerLogging", opts.EnableServerLogging,
		"outputDir", outputDir,
		"playbookName", playbookName,
	)

	return nil
}

// runReplay runs the synthetic workload and substitutes the key-value store
// implementation with a replay.
func runReplay(outputDir string, playbookName string, opts globalOptions) error {
	opts.Logger.Info(
		"Replaying a synthetic workload for a demo",
		"iterationCount", opts.IterationCount,
		"workerCount", opts.WorkerCount,
		"enableServerLogging", opts.EnableServerLogging,
		"outputDir", outputDir,
		"playbookName", playbookName,
	)

	serverWg := sync.WaitGroup{}
	defer serverWg.Wait()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	listener, err := net.Listen("tcp", "127.0.0.1:0") //nolint:noctx
	if err != nil {
		return err
	}

	serverWg.Go(func() { _ = runServer(ctx, listener, outputDir, opts) })

	httpClient := &http.Client{}
	client := httpreplay.NewHTTPReplayClient("http://"+listener.Addr().String(), httpClient)

	sessionKey := types.ReplaySessionKey("demo-session")
	config := replay.ReplaySessionConfig{
		StallTimeout: 5 * time.Second,
		QueryDelay:   50 * time.Millisecond,
	}

	maxTries := 5000
	for i := range maxTries {
		err := client.StartSession(context.Background(), sessionKey, types.PlaybookName(playbookName), config)
		if errors.Is(err, syscall.ECONNREFUSED) {
			if i + 1 == maxTries {
				return err
			}

			time.Sleep(1 * time.Millisecond)
			continue
		}

		if err != nil {
			return err
		}
		break
	}

	agentRole := types.AgentRole("kv-client")
	serverRole := types.ServerRole("kv-server")

	kv := kvstore.NewReplayingKVStoreService(agentRole, serverRole, client, sessionKey)

	wg := sync.WaitGroup{}
	defer wg.Wait()

	for id := range int(opts.WorkerCount) {
		wg.Go(func() { worker(id+1, kv, opts.IterationCount, opts.Logger) })
	}

	wg.Wait()
	if err := client.EndSession(context.Background(), sessionKey); err != nil {
		return err
	}

	opts.Logger.Info(
		"Replay finished",
		"iterationCount", opts.IterationCount,
		"workerCount", opts.WorkerCount,
		"enableServerLogging", opts.EnableServerLogging,
		"outputDir", outputDir,
		"playbookName", playbookName,
	)

	return nil
}

// runServer runs the netpb server capable of recording and replaying playbooks.
func runServer(ctx context.Context, listener net.Listener, outputDir string, opts globalOptions) error {
	var logger *slog.Logger
	if opts.EnableServerLogging {
		logger = opts.Logger.With("service", "http/server")
	} else {
		logger = slog.New(slog.DiscardHandler)
	}

	logger.Info("Starting the server", "address", listener.Addr().String(), "sessionDirectory", outputDir)

	playbooks := sqlitestore.NewSQLitePlaybookStore(outputDir, false)
	sessions := sessionstore.NewSessionStore()
	defer func() { _ = sessions.Close() }()

	server := httpserver.NewServer(playbooks, sessions, logger)
	stop := context.AfterFunc(ctx, func() { _ = server.Close() })
	defer func() { _ = stop() }()

	if err := server.Serve(listener); err != nil {
		return err
	}

	return nil
}

type globalOptions struct {
	Logger              *slog.Logger
	EnableServerLogging bool          // if true, server logger will be enabled
	IterationCount      uint          // number of loop iterations for the workload
	WorkerCount         uint          // number of concurrent workers for the synthetic workload
	RequestDelay        time.Duration // artificial delay for the key value store operations
}

func main() {
	logger := slog.New(tint.NewHandler(os.Stdout, &tint.Options{}))

	makeGlobalOptions := func(c *cli.Command) globalOptions {
		return globalOptions{
			Logger:              logger,
			EnableServerLogging: c.Bool("log-server"),
			IterationCount:      c.Uint("iterations"),
			WorkerCount:         c.Uint("worker-count"),
			RequestDelay:        c.Duration("delay"),
		}
	}

	cmd := &cli.Command{
		Usage:       "traffic record/replay demo using netpb",
		Description: "Proof of concept for netpb replay",
		Flags: []cli.Flag{
			&cli.UintFlag{
				Name:    "worker-count",
				Aliases: []string{"n"},
				Value:   3,
				Usage:   "number of concurrent workers for the demo",
			},
			&cli.UintFlag{
				Name:    "iterations",
				Aliases: []string{"i"},
				Value:   30,
				Usage:   "number of iterations for the synthetic workload (more iterations - more traffic per worker, takes longer)",
			},
			&cli.BoolFlag{
				Name:  "log-server",
				Value: false,
				Usage: "show server logs",
			},
			&cli.DurationFlag{
				Name:    "delay",
				Aliases: []string{"d"},
				Value:   80 * time.Millisecond,
				Usage:   "artificial delay for the synthetic workload requests (maximum value)",
			},
		},
		Commands: []*cli.Command{
			{
				Name:  "record",
				Usage: "record traffic",
				Flags: []cli.Flag{
					&cli.StringFlag{
						Name:    "output-directory",
						Aliases: []string{"o"},
						Usage:   "output directory for recorded playbooks",
						Value:   "./",
					},
					&cli.StringFlag{
						Name:    "playbook-name",
						Aliases: []string{"p"},
						Value:   "demo.db",
						Usage:   "output playbook name",
					},
					&cli.UintFlag{
						Name:    "chunk-size",
						Aliases: []string{"c"},
						Usage:   "chunk size in bytes that will be used for recording",
						Value:   32768,
					},
				},
				Action: func(ctx context.Context, c *cli.Command) error {
					return runRecord(
						c.String("output-directory"),
						c.String("playbook-name"),
						c.Uint("chunk-size"),
						makeGlobalOptions(c),
					)
				},
			},
			{
				Name:  "replay",
				Usage: "replay traffic",
				Flags: []cli.Flag{
					&cli.StringFlag{
						Name:    "output-directory",
						Aliases: []string{"o"},
						Usage:   "directory with recorded playbooks",
						Value:   "./",
					},
					&cli.StringFlag{
						Name:    "playbook-name",
						Aliases: []string{"p"},
						Value:   "demo.db",
						Usage:   "output playbook name",
					},
				},
				Action: func(ctx context.Context, c *cli.Command) error {
					return runReplay(
						c.String("output-directory"),
						c.String("playbook-name"),
						makeGlobalOptions(c),
					)
				},
			},
			{
				Name:  "dry-run",
				Usage: "run with neither record nor replay",
				Action: func(ctx context.Context, c *cli.Command) error {
					opts := makeGlobalOptions(c)
					kv := kvstore.NewKVStoreService(opts.RequestDelay)
					_ = kv.SetValue("shared-key", "1234")
					return runWorkload(kv, opts)
				},
			},
		},
	}

	if err := cmd.Run(context.Background(), os.Args); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}
