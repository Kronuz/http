# AGENTS

Orientation for anyone (human or agent) working on this library.

## What this is

A generic, extensible HTTP/1.1 application framework on **standalone Asio** with
`task::task` coroutines (Kronuz/task). It puts the application *above* the server, behind
one seam: the application implements one interface,
`task::task<void> HttpHandler::handle(Request&, ResponseWriter&)`, and the framework parses,
routes, negotiates, frames, and writes. Header-only. Read `README.md` for the shape,
`ARCHITECTURE.md` for the request lifecycle; this is the working notes.

## File map

```
http_message.h        Request + the buffered Response value + reason_phrase().
http_handler.h        HttpHandler (the seam; handle() returns task::task<void>) + ResponseWriter
                      (buffered/streamed output) + BodySink (push streaming).
http_body_stream.h    BodyStream: a request body read with co_await (a bounded channel the
                      connection feeds); the handler-facing read() and the feed's push().
http_router.h         Router — method/path dispatch; a thin binding over Kronuz/radix-router.
http_accept.h         Accept — content negotiation (Accept / Accept-Encoding / …), RFC 7231.
http_compression.h    Transparent response compression (Accept-Encoding → zstd/gzip).
http_conditional.h    Conditional requests — a weak ETag from the body + If-None-Match → 304.
http_range.h          Range requests — parse a single byte range (bytes=N-M / N- / -M).
http_request_parser.h RequestParser — transport-agnostic http-parser wrapper: bytes → Request,
                      with buffered-or-streamed body intake (the headers-complete hook).
http_asio.h           The Asio transport: the connection as a task::task (the
                      reactor::Session), the buffered ResponseWriter with compression,
                      keep-alive, the per-request watch (ConnectionInput), the per-request
                      abort hook (RequestAbort, a reactor::Abortable), the streamed-body
                      feed, and HttpAsioService (a thin adapter over reactor::TcpServer).
http_deferred.h       ReplyLimits, DeferredOptions, validate_reply: an owned stream's reply options.
http_owned_stream.h   OwnedStreamCapability: owned response streaming (ResponseWriter::stream()).
http_owned_stream_asio.h  Its Asio implementation, plain TCP and TLS.
http_owned_storage.h  Owned chunk storage and allocation refusal for owned streams.
http_asio_tls.h       Optional TLS adapter (the HttpAsioService constructor taking http::Tls); the server's
                      only OpenSSL user. Its connection is a reactor::tls::Stream (reactor's
                      reactor_tls_stream.h): OpenSSL reads and writes the non-blocking socket through a
                      BIO over it and waits for readiness, so an idle TLS connection keeps no
                      staging or BIO buffers.
http_response_parser.h ResponseParser: bytes → a response head and body, with framing, head and
                      body bounds; the client's parser.
http_client.h         The HTTP/1.1 client (target http::client, plain TCP): connect, exchange on
                      a task, run() for blocking callers (docs/design/client.md).
http_client_tls.h     The client's TLS and pool (target http::client_tls): handshake with SNI and
                      name verification over reactor::tls::Stream, Pool and Lease.
reactor (dep)         The generic Asio server runtime (Kronuz/reactor): the shared-nothing
                      reactor pool, accept/bind strategies, admission gate, and graceful
                      shutdown. Extracted from http_asio.h so other services share it.
examples/kv_store.cc  A complete REST app: buffered routes, a streamed response route, a
                      streamed request-body route (POST /bulk).
bench/bench_asio.cc Raw-Asio throughput ceiling (no framework) — the reference bench_http
                      is measured against.
examples/bench_http.cc Framework throughput: the same fixed response through HttpAsioService
                      (`--timeouts` turns on the production timeouts).
bench/server_compare.cc http_server_compare (-DHTTP_BUILD_BENCH=ON): a minimal Asio server,
                      reactor::TcpServer and http answering the same bytes. bench/run.sh and
                      bench/compare.sh drive it with wrk; bench/summarize.py takes medians.
test/test.cc          ctest: method dispatch, 404 vs 405, param capture (transport-agnostic).
test/deferred_test.cc, owned_stream_test.cc, owned_stream_asio_test.cc
                      ctest: reply validation, owned streaming.
test/coroutine_test.cc ctest "coroutine": coroutine handlers, BodyStream, disconnect cancels
                      reads not writes, the admission 503, the body cap's 413, shutdown.
test/readahead_test.cc ctest "readahead": the connection's read-ahead watch (its 4096-byte bound,
                      order, disconnect rules), the lazy watch and its first question, a
                      pipelined request inside the window at every alignment, a flood of
                      pipelined requests, bodies cut short, request smuggling, replies sent at
                      once, and the sliced reply write.
test/tls_asio_test.cc ctest "tls_asio": the TLS factory and its failure hook, and the TLS stream: keep-
                      alive across a long idle, pipelining, large bodies under a slow reader,
                      close with and without close_notify, stop with idle connections.
test/limits_test.cc   ctest "limits": each http::Limits field at its bound, close_idle() and the
                      phased stop, plain and over TLS.
test/timeouts_test.cc ctest "timeouts": the idle, header and inactivity timeouts over real TCP,
                      slow clients under and over them, stalled and slow readers.
docs/mechanisms/coroutine-handlers.md  How a request runs, is cancelled, admitted and stopped.
docs/status/phase7c-l3.md  The L3 ledger.
docs/TRANSPORT.md     TLS, connection and request limits, rejections.
docs/OWNED_STREAMING.md  Owned response streaming: framing, backpressure, footprint.
docs/AUDIT.md         Transport audit findings with their before/after measurements.
docs/perf/timeouts-cpu.md  Per-request CPU and latency against a minimal Asio server, with the
                      timeouts off and on, what each part of the connection input costs, and
                      how to reproduce it.
docs/perf/idle.md     Where an idle connection's bytes go, plain and TLS, by owner; the
                      numbers at 10K and 100K idle and idle connections per GiB.
bench/idle-cost/      The idle memory bench behind docs/perf/idle.md: server.cc holds the
                      connections run.py opens; ab.sh builds and runs arms; summarize.py and
                      load_ab.py (wrk throughput, latency, CPU per request) report.
test/asio_test.cc     ctest "asio": the transport end-to-end over real TCP — suspended
                      handlers, 503 backpressure, N reactors (both bind modes), keep-alive,
                      compression, streamed request bodies, error mapping.
```

## Dependencies (FetchContent, version-pinned)

- **asio** — [chriskohlhoff/asio](https://github.com/chriskohlhoff/asio) `asio-1-36-0`, header-only, `ASIO_STANDALONE` (no Boost). The runtime + TCP + coroutine substrate. Set `-DASIO_INCLUDE_DIR=<dir>` to reuse an existing checkout instead of fetching.
- **http-parser** — the Joyent `http_parser` fork (accepts custom methods).
- **radix-router** — the radix-tree path router behind `Router`.
- **compressors** — the deflate/gzip + zstd codecs behind response compression.
- **task** — [Kronuz/task](https://github.com/Kronuz/task): `task::task`, the one coroutine type of the handler API and the connection; tokens, deadlines, budgets and `await_asio` (`task::asio` linked). Declared before reactor, which builds against the same pin.
- **reactor** — [Kronuz/reactor](https://github.com/Kronuz/reactor): the server runtime (`reactor::TcpServer`, the per-reactor `task::asio_scheduler`).

There is **no dependency on Kronuz/server** — the Asio transport replaced the libev
one. Xapiand still uses Kronuz/server for its other (non-HTTP) services, but this
library does not.

## The seam — invariants that keep the moving parts contained

- **The handler is parser/transport/concurrency-agnostic.** It gets a `Request` and
  writes a `ResponseWriter`. It never sees the parser, the socket, or the loop. Don't
  leak any of those across the seam.
- **Scoped response ownership.** A handler answers before it completes, waiting with `co_await` bounded by `Request::deadline()`; an owned stream (`ResponseWriter::stream()`) is the one capability that outlives it. Never retain a stack writer or Request. Original socket IO must be reaped before releasing request or reply leases; acceptance is distinct from delivery.

- **Routing is application config.** `Router` (per-method radix trees + 404/405) is
  what Xapiand's hardcoded `prepare()` method-switch becomes.

## Parser choice (why http-parser, not llhttp)

http-parser's method table is fixed, and holds Xapiand's verbs (`CHECK`, `CLOSE`, `COMMIT`,
`COUNT`, `DUMP`, `FLUSH`, `INFO`, `OPEN`, `QUIT`, `RESTORE`, `UPDATE`, `UPSERT`, `WAL`) beside
the standard and WebDAV ones; any other method is `HPE_INVALID_METHOD`. Stock llhttp rejects
those verbs; its evaluation (`docs/perf/llhttp-evaluation.md` in http-parser) kept this
parser. The seam is parser-agnostic, so the choice is contained in
`http_request_parser.h`. Note http_parser has no `on_header_value_complete`, so headers
are paired via the field→value→field transition (`reading_value_`); fields after
headers-complete are the trailer section and go to `Request::trailers`, never to the
headers. A `CONNECT` request is answered and the connection closes: no tunnel is opened,
and what follows its header section is not a request.

## The un-stallable model (tasks on the loop)

One connection is one task (`detail::serve_connection` in `http_asio.h`, run as a
`reactor::Session` on the reactor's scheduler), and a handler is a child task awaited from
it on the same loop:

```cpp
co_await handler->handle(request, writer);   // suspends on whatever it waits for
```

A handler that waits `co_await`s, the loop serves other connections, and the task
resumes on the connection's own scheduler (`Request::scheduler()`, the reactor's). There is
no worker pool and no thread handoff. Invariants -- do not break these when touching `serve_connection`:

- **One in-flight handler per connection.** The connection task is the single owner of its
  `Request` and `ResponseWriter`; it does not read the next request until this one's
  response is written. So there is no pause/resume bookkeeping and no cross-thread
  handoff of the connection state -- the race class a callback FSM hides cannot arise.
- **A request's frame is never destroyed early.** The handler is a child task the
  connection awaits; the request, the writer and the `BodyStream` are declared before it,
  so a teardown that destroys the connection's frame destroys the handler's first, and
  otherwise every frame ends by completing. The session token (`SessionContext::stop`)
  reaches only the next request's reads and the TLS handshake, never the handler, its body
  reads or the reply's writes. Shutdown and hang-ups arrive as `Request::cancel`, never as a
  destroyed frame.
- **Admitted at the first byte, released when the response is settled.**
  `reactor->gate().enter()` at the request's first byte, so `wait_requests()` counts it;
  empty (or a first byte after `stop_accepting()`) means `RequestRejected(503, ...)` in the
  headers hook. The lease is a connection-scope local, reset after the write.
- **Tracked for the whole run, watched once the handler asks.** `RequestAbort` (a stack
  `reactor::Abortable`) is on the reactor's intrusive list from before the handler to after
  the write: `abort()` is `Request::cancel(task::cancel_reason::shutdown)`, `force()` closes the socket after the
  grace. `ConnectionInput::watch` keeps one read pending, up to 4096 bytes ahead of the
  parser. One rule reads it: a read error other than EOF (a reset, not our own cancellation)
  calls `Request::cancel(http::disconnected)`, and closes an owned-stream reply's
  exchange; EOF is a half-close, which ends reading and cancels nothing, so the requests already
  read are answered and the connection closes after the last one. A failed reply write also
  calls `Request::cancel(http::disconnected)`. Pipelined input the watch reads ends the watch for the rest of the
  request; `read()` hands those bytes to the parser first, in order, in whatever pieces its
  caller asks for, and nothing more is read ahead until they are all consumed, so at most 4096
  bytes are held outside the kernel. On plain TCP a request's watch is lazy: the request
  holds a `CancelWatch` hook, and the handler's first `cancel_token()` engages it, which reads
  the socket without waiting (`MSG_DONTWAIT`) to apply the same rules to what happened meanwhile
  and then arms the read. A handler that never asks costs no read, no wake-up and no syscall
  for the watch. A streamed body's watch starts at the body's end, lazy the same way unless the
  handler already asked (`RequestAccess::asked`), then armed at once. TLS watches from the
  start. `WatchGuard` unwatches and clears the hook on every exit.
- **A buffered reply is sent at once.** On plain TCP the connection socket is non-blocking,
  and the reply's head and body go out in one `write_some` before any asynchronous write: what
  the send buffer takes leaves without a trip through the loop's queue, and only the rest is
  written by `write_with_progress` (its deadlines included).
- **Cancel reads, never writes.** A handler stops reading at its next checkpoint once
  `Request::cancel_token()` is requested; the transport still writes the response (a
  half-closed client gets its answer). Nothing in the transport aborts a write for a
  disconnect.
- **The session token is checked at the top of the keep-alive loop.** A shutdown that
  arrived while a request ran ends the connection before its next read, and the next
  request's reads take the token, so `stop()` never waits on an idle connection.
- **Debug builds check affinity.** The writer and `BodyStream::read` assert they run on the
  connection's loop thread, whatever scheduler wraps the task there (a per-request wrapper
  scheduler on the loop passes): a handler body that moved to another thread must come back
  first.
- **Handlers are single-threaded per reactor but run on every reactor.** State shared
  across reactors still needs its own synchronization.

`test/coroutine_test.cc` proves each of these over real TCP; `docs/mechanisms/
coroutine-handlers.md` is the long form.

## Multi-reactor binding (portable)

`HttpAsioService` runs on a `reactor::TcpServer`: N `io_context`s on N threads
(shared-nothing). Binding N reactors to one port (handled by the runtime):

- **`reuse_port` true (Linux):** each reactor binds its own acceptor; the kernel
  load-balances. `AsioBindOptions{reuse_port=true}` (`AsioBindOptions` is an alias for
  `reactor::BindOptions`).
- **`reuse_port` false / macOS/BSD:** a second same-port bind is rejected, so one
  acceptor on reactor 0 distributes accepted connections round-robin (accepting each
  new socket directly onto its target reactor's `io_context`). Chosen automatically
  when `reuse_port` is off and there is more than one reactor. `asio_test [D2]` covers
  it.

## Request-body intake (three modes)

Chosen at headers-complete:

- **Buffered** (default): the body lands in `Request::body`. The up-front reservation
  from `Content-Length` is capped (`kMaxBufferedReserve`) so a hostile length can't
  force a giant allocation.
- **Push-streamed** (`on_request_body` returns a `BodySink`): body chunks go to the
  sink as parsed, on the reactor, nothing accumulated. For light per-chunk work.
  `asio_test [H]` streams a 2.4 MB NDJSON body and asserts `Request::body` stays empty.
- **Streamed** (`wants_body_stream` returns true): `handle()` starts as soon as the
  headers are in and reads `Request::body_stream` (a `BodyStream`) with
  `co_await body_stream->read(chunk)`. The connection feeds a bounded
  `asio::experimental::channel` (capacity 8 chunks) and suspends in `push()` when it is
  full, so back-pressure reaches the socket. `finish()` ends the stream (`eof`, sticky),
  `fail(ec)` ends it with an error after the buffered chunks, `abandon()` (the handler
  completed) releases a push that is waiting. The feed and the handler are children of
  the connection task joined by `task::when_all`: when the handler returns it requests the
  feed's source (linked to the session token), so a handler that answers without reading
  it all stops the feed and the connection closes after the response; `when_all` returns
  only when both completed, so the request and writer outlive the handler.
  The body is not capped. `asio_test [K]` (2 MB through a slow consumer, all reads on the
  one loop thread, a fast request served mid-stream, an over-read returns eof, a tiny
  body arriving with the headers) and `[L]` (stop() while a stream is mid-flight).
- The **buffered cap** (`Limits::max_body`, 16 MiB by default) is enforced
  by `RequestParser::set_body_limit`: a `Content-Length` over it stops the parse at
  headers-complete, and a chunked body stops it as bytes arrive; the connection throws
  `RequestRejected(413)`. The callbacks return -1 (http_parser treats 1 as "no body").

## Response transforms (generic knobs)

The Asio `ResponseWriter` applies three optional transforms at `serialize()`, in
order **conditional → range → compression**, each enabled on the service
(`enable_conditional()` / `enable_ranges()` / `enable_compression()`), all buffered
GET-oriented (the Asio writer buffers the whole response):

- **Conditional** (`http_conditional.h`): a weak ETag `W/"<fnv1a64 hex>"` from the
  body + `If-None-Match` → `304` (bodyless). Runs first so the ETag identifies the
  resource, not the wire bytes; a handler that set its own `ETag` is left alone.
  GET/HEAD 200s only.
- **Range** (`http_range.h`): a single byte range → `206 Partial Content`
  (`Content-Range`) / `416`; advertises `Accept-Ranges: bytes`. Forms `bytes=N-M`,
  `bytes=N-`, `bytes=-N`; a multi-range/unrecognized header serves the full 200. A
  206 is served uncompressed (range + content-coding is a tar pit). GET 200s only.
- **Compression** (`http_compression.h`): negotiates `Content-Encoding` from
  `Accept-Encoding` (via `http::Accept`) and compresses with Kronuz/compressors,
  setting `Content-Encoding` + `Vary`. Policy: compress only when the client
  *explicitly* advertised a coding we produce (absent `Accept-Encoding` → identity);
  skip below `min_size`, bodyless statuses (204/304/1xx), a 206 slice, an
  already-`Content-Encoding`'d response, and a result that didn't shrink. zstd
  preferred over gzip; HTTP `deflate` intentionally omitted (raw-vs-zlib ambiguity).

A `304` short-circuits range + compression; a `206` skips compression. `asio_test`
[I]/[J] cover conditional/range; the parsers (`if_none_match`, `parse_byte_range`)
also have direct unit coverage in `test/test.cc`.

## Limitations

- Ordinary Asio `write()` calls remain buffered. Optional response-side streaming uses `ResponseWriter::stream()` and its independently owned capability; exact-length and bounded chunked modes are described in `docs/OWNED_STREAMING.md`. Request-side push and concurrent pull streaming remain available.

## Build / test

```sh
cmake -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build
ctest --test-dir build              # http (unit) + asio (transport, ~2s)
./build/kv_store 8080
#   curl -XPUT localhost:8080/kv/k -d v ; curl localhost:8080/kv/k   # buffered
#   curl localhost:8080/stream/5                                     # chunked response
#   curl -XPOST localhost:8080/bulk --data-binary @big.ndjson        # streamed request body
./build/bench_http 8080 4 &  ./build/bench_asio 8081 4 &             # framework vs raw ceiling
```

`HttpAsioService(handler, reactors, const http::Limits&, http::Tls = {})` takes every bound whole in `Limits` (see `docs/TRANSPORT.md`); `max_clients` caps the sockets before destination dispatch, plain and TLS, and `connection_stats()` reports it. With `Tls::context` the connection is TLS (the constructor is in `http_asio_tls.h`): the accept timestamp starts the `tls_handshake` deadline, so destination queue wait consumes it, `tls_handshakes` caps those in progress, and the session token ends a pending handshake at shutdown. The phased stop (`stop_accepting`, `wait_requests`, `cancel_requests`, then `stop`) and `close_idle()` are in `docs/mechanisms/coroutine-handlers.md`.
