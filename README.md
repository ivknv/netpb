# netpb

netpb is a protocol-agnostic network traffic recording and replay tool. It is
designed for testing applications that communicate over network protocols,
particularly those involving concurrent request/response exchanges.

## Motivation

Conventional traffic replay tools typically serialize requests — one
request/response pair at a time in strict serial order. This breaks down when
the application under test requires making concurrent requests, since OS
scheduling, network timing, and other sources of non-determinism make it
impossible to guarantee a consistent order of events.

netpb addresses this with a compromise: instead of requiring requests to arrive
in the exact recorded order, the replay engine buffers out-of-order requests
and delivers each one only when its turn in the recorded sequence arrives. This
gives the application tolerance for ordering non-determinism while preserving
the deterministic content and relative sequencing of every exchange. The
trade-off is that buffering can introduce slight behavioral differences (which
are negligible under most circumstances), and if requests arrive in a mutually
incompatible order (e.g., the application under test emits requests that depend
on each other's responses but in reverse order), the replay session may
deadlock.

## Core Concepts

- **Session** — An active recording or replay process. A recording session
  captures data into a playbook; a replay session reads a playbook to reproduce
the traffic. Each session contains one or more streams.

- **Stream** — A bidirectional exchange between two peers. For example,
   an HTTP request (client → server) together with its response (server →
   client) forms one stream. Multiple streams can happen
   concurrently (interleave).

- **Message** — A unidirectional sequence of data within a stream. Every
   message has a sender and a receiver. A stream consists of one or more
   messages.

- **Peer names** — Endpoints are identified by opaque peer-name strings (e.g.,
  `"client"` and `"server"`, or `"producer"` and `"consumer"`). The tool treats
  them as arbitrary strings and matches streams purely by peer-name equality.
  There are no separate protocol or label fields, so a peer name may carry
  additional disambiguating information — much like an HTTP `User-Agent` string
  (this is unrelated to netpb's *protocol agents*). For example, a name such as
  `http-client` or `grpc/server-checkout` can embed the protocol and any
  per-stream detail needed to tell concurrent streams apart. This is only an
  example of a convention; the format is entirely up to the agent. Note that
  concurrent streams are already distinguished by their content — outgoing
  messages by the cumulative rolling hash, incoming messages by their position
  in the recorded sequence — so it is generally unnecessary to explicitly give
  each concurrent stream a unique label.

- **Chunk** — Data within a message is split into fixed-size chunks. A rolling
  hash is computed incrementally over each chunk in a message and stored alongside
  it in the database. These hashes are used during replay to quickly identify
  which recorded stream an incoming request belongs to.

## How Recording Works

A recording session is active until explicitly saved or cancelled. Within a
session, the user creates streams and records messages by streaming raw
binary data. The tool splits the data into chunks of a configurable size
(default 32 KiB), computes a rolling hash for each chunk, and persists
everything to a SQLite database. The entire recording session is committed
atomically.

## How Replay Works

A replay session loads a playbook and makes all chunks available to a
dispatcher that fans them out to individual streams. Each stream is
then replayed through an alternating outgoing/incoming protocol.

**Outgoing messages (send).** The application under test sends requests. The
replay engine computes the rolling hash incrementally for each chunk. After
each chunk, it queries the database for the chunk with a matching rolling hash,
which allows to identify the message ID and stream ID. This matching
using the rolling hash is what makes concurrent replay practical: it converges
on the correct stream with minimal buffering and database lookups. If
the hashes do not match any recorded message, the session fails immediately —
the tool does not attempt to guess or recover from unexpected input.

**Incoming messages (receive).** Once a stream has been identified, the
recorded response data for that stream is streamed back to the
application in accordance with the recorded chunk-level order of events.

**Ordering.** The replay engine tracks progress through the recorded sequence.
If a request arrives too early, it is buffered and delivered later. This allows
the application some freedom in request ordering. However, if requests that
depend on each other's responses arrive in a reversed order, the session may
deadlock — a configurable stall timeout detects this and fails the session.

## Integration

netpb runs as a standalone HTTP server. Protocol agents (e.g., for
HTTP, WebSockets, or custom protocols) connect to this server as separate
processes. The server itself is protocol-agnostic — it stores and replays raw
binary data without interpreting it.

Protocol agents act as proxies or gateways for the application
under test, during both recording and replay. Multiple agents can interact
with the same server concurrently, each recording or replaying their own
sessions. Users can implement custom protocol agents for any protocol using the
HTTP API. Reference agent implementations for common protocols are planned.

## Usage

Build and start the server:

```
go build ./cmd/netpb
./netpb serve -p 8080 -o ./sessions
```

See `api/openapi/` for the full API specification.
