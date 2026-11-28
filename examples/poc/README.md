NetPB: Proof of Concept
=======================

This directory contains a demo of NetPB record and replay functionality.
The demo implements a basic key-value store service that is used in a synthetic
workload with multiple concurrent workers.

The demo can be run in 3 modes:
1) Dry-run: synthetic workload without recording or replaying.
2) Record: synthetic workload is recorded using the NetPB record REST API.
3) Replay: key-value store service is *replaced by a replay* of a previously
 recorded workload using the NetPB replay REST API.

The key-value service intentionally adds randomized delays to method calls, so
it should take somewhere around 12-15 seconds to run the workload. This is done
intentionally to make the scheduling more chaotic and to simulate networking
latency.

# Key-Value Store Service

The service is described by the following interface (see `kvstore/kvstore.go`):
```go
type KVStoreService interface {
	SetValue(key, value string) error
	GetValue(key string) (string, error)
	DeleteValue(key string) error
}
```

Randomized delays (up to 80 ms by default) are added to each method call to
model networking and server response latency. It's designed purely to
demonstrate netpb's concurrent record and replay features. You can imagine it's
Redis, or some other external REST API.

Recording is done by wrapping the service instance (see `kvstore/recording_kvstore.go`).
Each method call records the method name, parameters and its call result by
using a NetPB record REST API client.

Replay is done by a different implementation of the interface (see
`kvstore/replaying_kvstore.go`), it substitutes the normal key-value store with
a NetPB replay REST API client. This also eliminates the artificial delay,
since the "real" key-value store is bypassed.

Both record and replay modes start a NetPB HTTP server in a background
goroutine.

# Running the Demo

Assuming you are in the `examples/poc` directory:

```bash
# Run in record mode
# This will create a file demo.db in the current working directory
go run ./cmd/poc record

# Now run in replay mode (will read the recorded demo.db file from the current
# working directory)
go run ./cmd/poc replay
```

By default the demo runs using 3 concurrent workers. **The number of workers
during recording and replay must match**, otherwise the replay will fail.

> [!NOTE]
> If you want to record multiple times, remove the previously recorded file.
> NetPB will not allow you to overwrite an existing playbook.

You can try running the demo with different parameters, run it with `-h` or
`--help` for the full list of options.

General usage:
```console
NAME:
   poc - traffic record/replay demo using netpb

USAGE:
   poc [global options] [command [command options]]

DESCRIPTION:
   Proof of concept for netpb replay

COMMANDS:
   record   record traffic
   replay   replay traffic
   dry-run  run with neither record nor replay
   help, h  Shows a list of commands or help for one command

GLOBAL OPTIONS:
   --worker-count uint, -n uint   number of concurrent workers for the demo (default: 3)
   --iterations uint, -i uint     number of iterations for the synthetic workload (more iterations - more traffic per worker, takes longer) (default: 30)
   --log-server                   show server logs
   --delay duration, -d duration  artificial delay for the synthetic workload requests (maximum value) (default: 80ms)
   --help, -h                     show help
```

You can also change the output directory and playbook filename when using the
`record` and `replay` commands. For record mode, you can adjust the chunk size
using the `--chunk-size` flag (defaults to 32 KiB). If you set it to a very
small value, like 8 bytes, you will be able to observe traffic fragmentation
and interleaving in the recorded playbook.

When running the recording demo, you will see something like this:
```console
Nov 29 00:01:10.764 INF Recording a synthetic workload for a demo iterationCount=30 workerCount=3 requestDelay=80ms enableServerLogging=false outputDir=./ playbookName=demo.db
Nov 29 00:01:10.846 INF request  service=KVStoreService workerID=worker-3 requestID=1 method=SET key=worker-3-state value=starting
Nov 29 00:01:10.846 INF request  service=KVStoreService workerID=worker-2 requestID=1 method=SET key=worker-2-state value=starting
Nov 29 00:01:10.846 INF request  service=KVStoreService workerID=worker-1 requestID=1 method=SET key=worker-1-state value=starting
Nov 29 00:01:10.864 INF response service=KVStoreService workerID=worker-1 requestID=1 method=SET key=worker-1-state value=starting err=<nil>
Nov 29 00:01:10.864 INF request  service=KVStoreService workerID=worker-1 requestID=2 method=GET key=worker-1-state
Nov 29 00:01:10.867 INF response service=KVStoreService workerID=worker-1 requestID=2 method=GET key=worker-1-state value=starting err=<nil>
Nov 29 00:01:10.867 INF request  service=KVStoreService workerID=worker-1 requestID=3 method=SET key=worker-1-state value=active
...
Nov 29 00:01:23.963 INF request  service=KVStoreService workerID=worker-2 requestID=299 method=DELETE key=worker-2-state
Nov 29 00:01:23.985 INF response service=KVStoreService workerID=worker-2 requestID=299 method=DELETE key=worker-2-state err=<nil>
Nov 29 00:01:23.985 INF request  service=KVStoreService workerID=worker-2 requestID=300 method=DELETE key=worker-2-result
Nov 29 00:01:24.008 INF response service=KVStoreService workerID=worker-2 requestID=300 method=DELETE key=worker-2-result err=<nil>
Nov 29 00:01:24.008 INF request  service=KVStoreService workerID=worker-2 requestID=301 method=GET key=shared-key
Nov 29 00:01:24.041 INF response service=KVStoreService workerID=worker-2 requestID=301 method=GET key=shared-key value=1234 err=<nil>
Nov 29 00:01:24.045 INF Recording finished iterationCount=30 workerCount=3 requestDelay=80ms enableServerLogging=false outputDir=./ playbookName=demo.db
```

The logs show all the method calls that were performed during the synthetic
workload with all the parameters and call results.

After recording, you can also inspect the recorded playbook (demo.db) using
a SQLite browser. The actual recorded traffic is stored in the `chunks` table.
This will give you a rough idea of the data model.

After running the replay you'll see roughly the same logs (it is a replay after all):
```console
Nov 29 00:03:45.153 INF Replaying a synthetic workload for a demo iterationCount=30 workerCount=3 enableServerLogging=false outputDir=./ playbookName=demo.db
Nov 29 00:03:45.155 INF request  service=KVStoreService workerID=worker-3 requestID=1 method=SET key=worker-3-state value=starting
Nov 29 00:03:45.155 INF request  service=KVStoreService workerID=worker-2 requestID=1 method=SET key=worker-2-state value=starting
Nov 29 00:03:45.155 INF request  service=KVStoreService workerID=worker-1 requestID=1 method=SET key=worker-1-state value=starting
Nov 29 00:03:45.156 INF response service=KVStoreService workerID=worker-1 requestID=1 method=SET key=worker-1-state value=starting err=<nil>
Nov 29 00:03:45.156 INF request  service=KVStoreService workerID=worker-1 requestID=2 method=GET key=worker-1-state
Nov 29 00:03:45.156 INF response service=KVStoreService workerID=worker-1 requestID=2 method=GET key=worker-1-state value=starting err=<nil>
Nov 29 00:03:45.156 INF request  service=KVStoreService workerID=worker-1 requestID=3 method=SET key=worker-1-state value=active
...
Nov 29 00:03:45.362 INF request  service=KVStoreService workerID=worker-2 requestID=299 method=DELETE key=worker-2-state
Nov 29 00:03:45.362 INF response service=KVStoreService workerID=worker-2 requestID=299 method=DELETE key=worker-2-state err=<nil>
Nov 29 00:03:45.362 INF request  service=KVStoreService workerID=worker-2 requestID=300 method=DELETE key=worker-2-result
Nov 29 00:03:45.362 INF response service=KVStoreService workerID=worker-2 requestID=300 method=DELETE key=worker-2-result err=<nil>
Nov 29 00:03:45.362 INF request  service=KVStoreService workerID=worker-2 requestID=301 method=GET key=shared-key
Nov 29 00:03:45.362 INF response service=KVStoreService workerID=worker-2 requestID=301 method=GET key=shared-key value=1234 err=<nil>
Nov 29 00:03:45.362 INF Replay finished iterationCount=30 workerCount=3 enableServerLogging=false outputDir=./ playbookName=demo.db
```

You will likely notice that the replay completes way faster than `dry-run` or
`record`. In this case, the time to complete went down to 0.209s from 13.281s
(over 60x speedup). That's because it bypasses the "real" service! Instead of
interacting with a key value store service, the workers send their requests to
NetPB replay REST API, which provides the matching responses. If a worker sends
the request (or fragment) out of order, it's simply delayed until its turn
arrives based on the recorded playbook. It's a very powerful technique.

The synthetic workload always verifies the values it has just set, so if the
replay didn't work correctly, you would see the demo exiting with a panic. This
allows us to confirm that the replay actually works.

The demo can also be run with a different number of workers, iteration count or
using a very small chunk size to force fragmentation. These parameters must
match during recording and replay (chunk size is read automatically during
replay).

# Conclusions

The demonstrated proof of concept shows that the replay does in fact work. The
example service is deliberately simple, designed to demonstrate NetPB's
capabilities. Among other things, it highlights significant performance
benefits of replay for otherwise slow external APIs.

To wrap it up:
- The demo proves that it can handle concurrent requests, which is beyond what
  other testing tools can do.
- NetPB is protocol agnostic &#8212; it operates on opaque blobs of data.
  Support for arbitrary protocols can be added independently.
- Recording and replay involve using the REST API (see `api/openapi` in the
  project root for the OpenAPI specs). This allows to record and replay complex
  processes distributed across multiple machines if necessary. It also makes it
  easier to integrate into arbitrary codebases, you don't have to use Go in
  your project.
- Replay bypasses the real service, this can lead to much better performance if
  the real service is not very fast (when over ~1 ms round trip time, which is
  most of the time).
- More importantly, bypassing the real service ensures that application under
  test does not destroy any real data, it eliminates test flakiness from
  unreliable networking and external infrastructure instabilities.
- Feel free to check out the source code for the proof of concept, you can
  start with `cmd/poc/main.go`.
