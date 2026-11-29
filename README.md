NetPB
=====
![Build status](https://img.shields.io/github/actions/workflow/status/ivknv/yadisk/lint_and_test.yml)
![GitHub go.mod Go version](https://img.shields.io/github/go-mod/go-version/ivknv/netpb)
[![Go Reference](https://pkg.go.dev/badge/github.com/ivknv/netpb.svg)](https://pkg.go.dev/github.com/ivknv/netpb)
![GitHub Release](https://img.shields.io/github/v/release/ivknv/netpb?include_prereleases)
![GitHub License](https://img.shields.io/github/license/ivknv/netpb)

## Table of Contents
1. [Introduction](#introduction)
2. [Motivation](#motivation)
3. [Project Status](#project-status)
   - [Proof of Concept](#proof-of-concept)
   - [Roadmap](#roadmap)
4. [Usage](#usage)
5. [Core Concepts](#core-concepts)
6. [Integration](#integration)
7. [How Recording Works](#how-recording-works)
8. [How Replay Works](#how-replay-works)

## Introduction

NetPB (**net**work **p**lay**b**ack) is a protocol-agnostic network traffic
recording and replay tool. It is designed for testing applications that
communicate over network protocols, particularly those involving concurrent
request/response exchanges.

## Motivation

Conventional traffic replay tools typically work with serialized requests
&#8212; one request/response pair at a time in strict serial order. This is
insufficient when the application under test requires making concurrent
requests, since OS scheduling, network timing, and other sources of
non-determinism make it impossible to guarantee a consistent order of events.

NetPB addresses this with a compromise: instead of requiring requests to arrive
in the exact recorded order, the replay engine simply delays out-of-order
requests and delivers each one only when its turn in the recorded sequence
arrives. This gives the application tolerance for ordering non-determinism
while preserving the deterministic content and relative sequencing of every
exchange.

It's intended to run as a standalone HTTP server and interacted with through a
REST API. It's protocol-agnostic, operates on raw data. Support for specific
protocols is provided independently by *protocol agents*. These are independent
implementations that interact with NetPB using it's REST API and act as bridges
between the NetPB server and the application under test.

## Project Status

### Proof of Concept

If you want to see a demonstration of NetPB's replay capabilities that exist
today, check out the [examples/poc](examples/poc/) directory. It contains an
example application that implements a toy key-value store service and uses
NetPB to record and replay its traffic. The README inside that directory walks
you through the demo and discusses the results.

### Roadmap

- [x] Core record/replay engine.
- [x] OpenAPI spec.
- [x] REST API implementation for recording/replaying traffic.
- [x] Basic CLI to run the server.
- [x] Property-based replay engine test-suite covering half-duplex and
  full-duplex protocols.
- [x] Property-based test-suite for the record/replay REST API.
- [x] API clients for Go.
- [x] Proof of concept demonstrating the tool's capabilities.
- [ ] **Protocol agent implementation for HTTP (current goal).**
   - [ ] Support for WebSocket.
- [ ] Client-side ordering of recorded chunks to ensure networking and server's
  goroutine scheduling cannot reorder the sequence of events from concurrent
  API requests.
- [ ] Full API idempotency using idempotency keys (currently only session
  control API is idempotent).
- [ ] Direct in-process clients that use the package's Go API directly.

## Usage

Build and start the server:

```
go build ./cmd/netpb
./netpb serve -p 8080 -o ./sessions
```

This will start the HTTP server at port `8080`, the playbooks will be written and
read from the `./sessions` directory. See `--help` for more options.

See `api/openapi/` for the full REST API specification.

## Core Concepts

- **Playbook** &#8212; a recorded traffic capture. It maintains the original
  sequence of events. It's normally stored as a SQLite database.

- **Session** &#8212; an active recording or replay process. A recording session
  captures data into a playbook; a replay session reads a playbook to reproduce
  the traffic. Each session contains one or more conversations.

- **Stream** &#8212; a bidirectional exchange between two peers. For example,
  an HTTP request (client to server) together with its response (server to
  client) forms one stream. Multiple streams can happen concurrently
  (interleave).

- **Conversation** &#8212; a group of related concurrent streams. Multiple
  streams can be active concurrently within a conversation. Each stream within
  the conversation is identified by its **slot** number. For example, we could
  assign slot `0` for requests and slot `1` for responses for HTTP/2, allowing
  full-duplex communication.

- **Message** &#8212; a unidirectional sequence of data within a stream. Every
   message has a sender and a receiver. A stream consists of one or more
   messages.

- **Peer names** &#8212; peers are identified by opaque strings (e.g.,
  `"client"` and `"server"`, or `"producer"` and `"consumer"`). The tool treats
  them as arbitrary strings and matches streams purely by peer-name equality.
  There are no separate protocol or label fields, so a peer name may carry
  additional disambiguating information &#8212; much like an HTTP `User-Agent`
  string. For example, a name such as `http-client` or `grpc/server` can embed
  the protocol and any additional detail needed to tell concurrent streams
  apart. This is only an example of a convention; the format is entirely up to
  the user. Note that concurrent streams are already distinguished by their
  content &#8212; outgoing messages by the cumulative rolling hash, so it is
  not generally necessary to explicitly give each concurrent stream a unique
  label.

- **Chunk** &#8212; data within a message is split into fixed-size chunks. A
  rolling hash is computed incrementally over each chunk in a stream and stored
  alongside it in the database. These hashes are used during replay to quickly
  identify which recorded stream an incoming request belongs to.

## Integration

<p align="center">
    <img alt="Integration Diagram" src="figures/integration.svg" width="500"/>
</p>

NetPB runs as a standalone HTTP server. Protocol agents (e.g., for HTTP,
WebSocket, or custom protocols) connect to this server as separate processes
using the REST API. The server itself is protocol-agnostic &#8212; it stores
and replays raw binary data without interpreting it.

Protocol agents act as proxies or gateways for the application under test,
during both recording and replay. Multiple agents can interact with the same
server concurrently, each recording or replaying their own sessions. Protocol
agents for any protocol can be implemented independently using the HTTP REST
API.

## How Recording Works

After starting the recording session, the protocol agent creates conversations
and records messages by streaming raw binary data. The tool splits the data
into chunks of a configurable size (default 32 KiB), computes a rolling hash
for each chunk, and persists everything to a SQLite database.

## How Replay Works

During replay, protocol agent streams raw data to and from the NetPB server.
The server forces the original recorded order of events by delaying the
out-of-order requests.

Inputs are progressively fingerprinted by computing rolling hashes (including
the chunk metadata) and matched against the currently dispatched chunk in the
replay session. If the hash matches, the incoming chunk is consumed and the
replay session advances to the next chunk. Otherwise, if the hash doesn't
match, the input is delayed until it matches. This is an oversimplification,
the actual implementation is more complicated, but this is the core idea behind
this whole project.
