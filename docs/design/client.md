> Status: DRAFT rev 2 (2026-12-07), building. The Xapiand lead agreed to the API on four
> conditions (Detent msg-911, under "Targets"); the design review (Detent
> `.campaign/detent/reviews/http-client-adoption-design.md`, CHANGES) is answered here: F1 "TLS in
> reactor", F2 `pending()`, F3 "Reuse", F4 the lifecycle table, "Shutdown and destruction" and
> "Qualification", F5 `acquire`, F6 Limit 2, F7 "Blocking callers". Quest `http-client-adoption`
> (EX-2) of the Detent campaign.

# http clients: one parser, one driver, one pool

Reads http http:24d2416, reactor reactor:d28e5e0, task task:477a7d3, http-parser http-parser:38950a0
and Detent Detent:f517a8f (`src/detent_delivery/namespace_session.cc`, `connection_cache.cc`,
`include/detent_transport/https_client.hh`, `src/detent_relay/http_upstream.cc`). The earlier
candidate is http `track/http-integration` (http:bd3e8e1).

## Summary

Detent runs three private HTTP/1.1 clients, each with its own wiring of http-parser, its own
read loop and its own error mapping. This design gives http the client half of the protocol it
already serves, in the shapes it already has, so the three clients become callers:

1. **Messages.** `http::Request::serialize()` writes a request, mirroring
   `http::Response::serialize()`. `http::ResponseParser` reads a response, mirroring
   `http::RequestParser`: bytes in, a completed `http::Response` out, or the body handed to an
   `http::BodySink` chosen at headers-complete.
2. **Driver.** One `task::task` exchange over any Asio stream: write the request, read until the
   parser completes, under the caller's cancel token. A blocking caller runs the same task on a
   private `io_context` through `http::client::run`; there is no second driver.
3. **TLS.** http's `detail::TlsStream` moves to reactor as `reactor::tls::Stream`, so the server and
   the client share one TLS stream, and gains `pending()` for reuse checks.
4. **Pool.** A fixed-capacity, single-executor pool of verified TLS connections keyed by endpoint,
   TLS context and an opaque 32-byte binding, with the lifecycle table below.

Server-only builds fetch nothing new; client-only builds fetch neither the router nor the
compressors; plain-only clients need no OpenSSL. No Detent wire byte changes.

## Why

| Client | Style | Today |
| --- | --- | --- |
| Delivery W5 session (`namespace_session.cc`, `connection_cache.cc`) | Coroutine, TLS, keep-alive, streamed frames | http-parser wiring, 4 KiB reads, a private one-executor connection cache |
| Relay upstream (`http_upstream.cc`) | Blocking, TLS, `Connection: close` | http-parser wiring, 16 KiB reads, an `io_context` per attempt stepped by `run_one_until` |
| Health probe (`https_client.hh`) | Blocking over a task, TLS or plain | http-parser wiring, 4 KiB reads |

Each wires the same parser differently: one rejects duplicate headers, one appends them, one
ignores them; two bound the body, one bounds the wire. EX-2 (Detent `docs/EXTRACTION_CHECKLIST.md`)
requires them to share one implementation in http, with TLS in reactor.

## Why not the earlier candidate

`track/http-integration` (10 commits, 2,681 lines) is the obvious starting point and is not taken:

1. It predates http on task (144 commits behind main): its Asio driver races operations with
   `asio::awaitable`, which D7 (one coroutine type) rules out.
2. It carries a second, POSIX `poll` driver for blocking callers. A blocking caller can run the
   task driver on its own loop, so the POSIX driver is a second implementation of one thing.
3. It re-scans every head byte before http-parser parses it and copies every body byte through a
   4 KiB staging block. Its paired screen kept +13.2% caller CPU on 100K identity responses and
   8-9 µs per small request, and nothing attributed the gap to anything else.
4. Its prerequisites (opt-in repeated Content-Length in http-parser, bounded gzip in compressors,
   unique owners in allocators) served Detent's plain polling client, which Detent has since
   deleted. No remaining caller needs them.

Its tests seed the qualification list below; its code is not taken.

## Mechanism

### Messages

`Request::serialize()` writes `METHOD target HTTP/1.1`, the headers in the caller's order,
`Connection: keep-alive` or `close` from `keep_alive`, `Content-Length` when the body is
non-empty or the method is POST, PUT or PATCH, then the body. It throws `std::invalid_argument`
on a control byte or a reserved field (Connection, Content-Length, Transfer-Encoding, Upgrade) in
a header. Detent passes Host first, so its bytes stay as they are:

```text
POST /v2/distribution/session/next HTTP/1.1\r\nHost: h\r\nAuthorization: Bearer t\r\n
Content-Type: application/json\r\nConnection: keep-alive\r\nContent-Length: n\r\n\r\n{...}
```

`ResponseParser` wraps http-parser for responses as `RequestParser` does for requests:

| Call | Does |
| --- | --- |
| `ResponseParser(Limits = {}, bool head_request = false)` | Limits: `head_bytes` (65,536 field and value bytes), `fields` (128), `body_bytes` (a buffered body), `wire_bytes` (all bytes fed) |
| `set_headers_callback(fn)` | `fn(const Response&) -> std::unique_ptr<BodySink>`: validate the head (throw to refuse), return a sink to stream the body, or null to buffer it |
| `set_head_admission(fn)` | `fn(std::size_t)`, called from the header callbacks with each field and value fragment's bytes before it is stored, and with `field_bytes` (96) per completed field; a throw stops the parse at that callback (Limit 2) |
| `feed(data, n) -> consumed` | Stops at the end of the response: `consumed < n` means bytes past it. Callback exceptions are caught and rethrown after http-parser returns, never thrown through its frames |
| `eof()` | Ends an EOF-delimited body; otherwise throws `Error{truncated}` |
| `complete()`, `keep_alive()`, `http_minor()`, `take() -> Response` | `keep_alive()` is http-parser's verdict and false for EOF framing |

The response keeps every field in arrival order with its name lowered once; `content_type` holds
the first Content-Type value. It refuses what Detent's three clients refuse between them: a
version other than 1.x, 101 and upgrades, trailers, a second Transfer-Encoding field, and anything
http-parser rejects in strict mode (conflicting or repeated Content-Length, Transfer-Encoding with
Content-Length, malformed chunks). 1xx responses are skipped, at most 8. HEAD, 204 and 304 are
bodyless. Duplicate fields of other names are the caller's to judge: the session refuses them,
the relay joins their values, the health probe ignores them, as today.

### Driver

```cpp
namespace http::client {
task::task<asio::ip::tcp::socket> connect(const asio::any_io_executor&, const asio::ip::tcp::endpoint&,
                                          task::cancel_token);
task::task<reactor::tls::Stream> connect(const asio::any_io_executor&, const asio::ip::tcp::endpoint&,
                                         asio::ssl::context&, const std::string& hostname,
                                         task::cancel_token);  // http_client_tls.h
template <class Stream>
task::task<void> exchange(Stream&, std::string_view wire, ResponseParser&, task::cancel_token);
template <class T, class Work>   // Work: (task::asio_scheduler&, task::cancel_token) -> task::task<T>
T run(std::chrono::steady_clock::time_point expires, const task::cancel_token& stop, Work);
}
```

`exchange` writes the wire bytes, then reads into a 1 KiB frame-held buffer and feeds the parser until
it completes; a read that fills the buffer moves the rest of the response to one 16 KiB heap
buffer, so a small response allocates no buffer and the frame stays small. Bytes past the complete response fail it with
`Error{framing}` ("bytes after the response"), as Detent's session refuses them today (F3). A
read's EOF before completion goes to `eof()`, which completes an EOF-delimited body; any other
read error before completion is `Error{truncated}`, so a cancelled read never completes an
EOF-delimited body. Every await is `task::await_asio` with the caller's token, whose cancellation
completes the original operation before the frame resumes: buffers, stream and parser outlive
the operation, which is the authentic-settlement property EX-2 asks for. Deadlines are the
caller's `task::deadline`, one absolute expiry across connect, handshake, write and reads.

### Blocking callers

`run` builds a private `io_context` and `task::asio_scheduler` on the calling thread, spawns
`work(scheduler, token)` there and runs the loop until it ends. The token is a `task::deadline`
at `expires` made on that private loop's scheduler, linked to a `task::cancel_source` that a
`task::cancel_callback` on the caller's `stop` token requests through `post_call`, so a stop from
any thread lands on the loop. It returns the
work's value, throws `Error{deadline}` when the work failed after the deadline expired, and
otherwise rethrows the work's exception.

`run` throws `std::logic_error` when called with `task::current()` set (F7): on a reactor or task
thread a blocking exchange would stall that loop up to its deadline, and deadlock until the
deadline when the peer is served by the same loop. Blocking callers run on their own threads:
Detent's relay upstream (the mirror service's thread) and the health probes (the CLIs' main).

### Errors

| What | Thrown | Session maps it to | Relay maps it to | Health maps it to (unchanged) |
| --- | --- | --- | --- | --- |
| Framing, bytes after the response | `Error{framing}` | `std::invalid_argument` | `UpstreamUnavailable` | `runtime_error("health response framing")` |
| Limits | `Error{limit}` | `std::invalid_argument` | `UpstreamUnavailable` | `runtime_error("health response bound")` |
| Response cut short | `Error{truncated}` | `SourceUnavailableError` ("closed before complete response") | `UpstreamUnavailable` | `runtime_error("health response bound")` |
| Certificate or name | `Error{trust}` | `SourceTrustError` | `UpstreamUnavailable` | `runtime_error` |
| Deadline (`run` only) | `Error{deadline}` | (its own deadline: `SourceUnavailableError`) | `UpstreamUnavailable` | `runtime_error("health deadline")` |
| Socket, TLS record | `asio::system_error` | Deadline expired: `SourceUnavailableError`; else rethrown | `UpstreamUnavailable` | rethrown |
| Head refused by a callback or the admission hook | the callback's exception | itself | itself | n/a |
| Pool full | `Error{pressure}` | `SourceUnavailableError` | n/a | n/a |

Well-formed statuses are values, never errors; session and schema errors stay in Detent.
`Error` derives from `std::runtime_error` and carries `Failure failure()`.

### TLS in reactor

`reactor::tls::Stream` (`reactor_tls_stream.h`, target `reactor::tls`) is http's current
`TlsStream` with its server behavior and bytes unchanged (msg-911 condition 3): the constructor
takes an open socket and the context, as the server's accept path does today, and is not
changed. A client cannot hold a stream before TCP connect (the constructor sets the socket
non-blocking, which throws on an unopened socket; review probe P1), so the client constructs it
after connecting (F1): `connect` opens and connects the TCP socket, then builds the stream on it,
calls `bind_hostname`, handshakes, and fails with `Error{trust}` when `SSL_get_verify_result` is
not `X509_V_OK`, else with the handshake's `asio::system_error`. The stream lives in `connect`'s
frame until the handshake's operation completes and is returned by move; a failed or cancelled
connect destroys the SSL object it made, so a retry builds a new one.

`pending()` is true when the connection holds anything a request would read before its response
(F2): `SSL_has_pending` (decrypted bytes or an unprocessed record read ahead; probe P2), received
bytes in the BIO not yet given to OpenSSL, or a non-blocking `MSG_PEEK` of one byte on the socket
that returns a byte, EOF (the peer's FIN on an idle connection; probe P3) or an error. Only
`would_block` answers false. The server's handshake classifier stays in http. Contexts come from
`reactor::tls::configure()` and names from `bind_hostname()`, as today. `http_asio_tls.h` keeps
no forwarding name at the old path (msg-911 condition 4): its callers move in the same landing.

### Pool

```cpp
template <class Allocator = std::allocator<std::byte>> class Pool;   // shared_ptr-owned
struct Key { asio::ip::tcp::endpoint endpoint; std::shared_ptr<asio::ssl::context> tls;
             std::array<unsigned char, 32> binding; std::string hostname; };
static std::shared_ptr<Pool> Pool::make(asio::any_io_executor, std::size_t capacity, Allocator = {});
Lease Pool::acquire(const Key&, const asio::any_io_executor& caller);
      // std::invalid_argument on an executor other than the pool's (F5), counters untouched;
      // Error{pressure} when every entry is leased; std::logic_error once closed
task::task<void> Lease::connect(task::cancel_token);   // Fresh: connect, handshake, verify; else a no-op
task::task<void> Lease::exchange(std::string_view wire, ResponseParser&, task::cancel_token);
void Lease::retire() noexcept;                         // the caller's veto: never reused
reactor::tls::Stream& Lease::stream();
void Pool::close() noexcept;                           // on the executor, before its loop ends
PoolStats Pool::stats() const;                         // connects, handshakes, reuse_attempts, reuses,
                                                       // retirements, pressure, live, leased, peak_live
```

The binding carries the caller's credential partition (Detent hashes hostname and token), so a
connection authenticated for one token is never leased to another. A lease holds the pool alive.
Entries, streams included, are allocated with the caller's allocator, so Detent keeps charging
them to its ledger. The pool is unlocked: every call runs on its executor, which `acquire` checks
(F5).

**Reuse** (F3). The pool takes reuse only from the lease's last exchange: a verdict of reuse needs
the parser complete, `keep_alive()`, and no byte past the response (the exchange fails otherwise).
A failed connect, a failed or cancelled exchange, or the caller's `retire()` narrows it to retire;
nothing widens it. At release and again at acquire, `pending()` retires the connection. A lease
with no exchange retires at release.

| State \ event | `acquire`, key matches | `acquire`, no match | `connect` succeeds | `connect` fails (TCP, handshake, trust, cancel, deadline) | `exchange` complete, keep-alive, nothing past it | `exchange` fails (framing, limit, truncated, bytes past it, cancel, deadline) | `retire()` | release | `close()` |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Empty | - | Fresh in the first Empty slot; `live`+1, `leased`+1, `peak_live` | - | - | - | - | - | - | - |
| Fresh (leased, no connection) | not offered | - | Leased; `connects`+1 at TCP, `handshakes`+1 at verify | Fresh, no connection (the stream died in `connect`); `connects`+1 if TCP connected; `connect` may run again | `std::logic_error` | `std::logic_error` | verdict retire | Empty; `retirements`+1, `live`-1, `leased`-1 | marked: release goes to Empty |
| Leased (verified) | not offered | - | no-op | - | verdict reuse | verdict retire | verdict retire | verdict reuse, not closed, `!pending()`: Idle (`reuses`+1 if it was reused); else Empty, socket closed, `retirements`+1, `live`-1; `leased`-1 either way | marked: release goes to Empty |
| Idle (verified) | `pending()`: Empty, `retirements`+1, `live`-1, keep looking; else Leased, `reuse_attempts`+1, `leased`+1 | evicted when no slot is Empty: Empty, `retirements`+1, then Fresh | - | - | - | - | - | - | Empty, socket closed, `retirements`+1, `live`-1 |

A lookup answers the first Idle match that passes `pending()`, else a Fresh entry in the first
Empty slot, else in the first Idle slot (evicted), else `pressure` (`pressure`+1). There is no
waiter list. An Idle connection whose peer closed it, reset it or wrote to it is retired at the
acquire that finds it, which then answers Fresh (F2).

**Shutdown and destruction** (F4). `close()` runs on the pool's executor: it retires every Idle
entry, marks leased entries to retire at release, and makes later `acquire` calls throw
`std::logic_error`. After `close()` and the last release the pool owns no socket, so its memory
may be freed on any thread. The owner calls `close()` (or drops the last reference to an unleased
pool) on the executor before its loop stops; the destructor retires what is left, which is
correct only while the loop's `io_context` is alive. Leases end on the executor, in the frames of
the tasks that hold them, before the loop's teardown.

### Targets

| Target | Needs | Fetches |
| --- | --- | --- |
| `http::http` (server, `HTTP_BUILD_SERVER`, default ON) | as today | radix-router, compressors, http-parser, Asio, task, reactor |
| `http::client` (`HTTP_BUILD_CLIENT`, default ON) | messages, parser, driver, plain connect | http-parser, Asio, task |
| `http::client_tls` (with `HTTP_BUILD_CLIENT` and OpenSSL 3) | `http::client`, `reactor::tls`, TLS connect, pool | + reactor, OpenSSL 3 |

msg-911's conditions: `http::http` keeps its name and `HTTP_BUILD_SERVER` stays default ON, and a
server-only build fetches nothing it does not fetch today (1); reactor's TLS is its own target
`reactor::tls`, so a reactor user without TLS links no OpenSSL (2); the server's TLS behavior and
bytes do not change (3); no forwarding header at the old TlsStream path (4).
`http_message.h`, `http_handler.h`'s `BodySink` and the parser stay header-only and shared by both
halves; the client headers include no server header.

## Detent adoption

| Deleted from Detent | Replaced by |
| --- | --- |
| `connection_cache.cc`, `connection_cache_internal.hh` (the cache, its lease, its binding hash's use) | `http::client::Pool` |
| `namespace_session.cc`: http-parser settings, header map, header admission, read loop, connect and handshake | `ResponseParser` + its admission hook + a frames `BodySink`; `Pool::Lease`; `exchange` |
| `http_upstream.cc`: `attempt()`, its `run_one_until` stepping, its parser | `exchange` under `run` |
| `https_client.hh`: `exchange_health`, `fetch_health`, `fetch_plain_health` | `connect` + `exchange` under `run`; `https_health`/`http_health` stay as adapters |
| `detent_delivery_http`'s and `detent-relay`'s direct http-parser links | `http::client` |

Detent keeps request bodies, header validation of its own media types, session semantics, the
frames decoder, ledger charges and error classes. `FramesResponseDecoder` keeps its public
`feed`/`eof`/`done`/`reusable` so its wire tests stand.

## Qualification

Each lifecycle cell and finding has a test that checks values (http `test/client_test.cc` and
`test/client_tls_test.cc`; reactor `test/tls_stream_test.cc`; Detent's delivery and relay tests):

1. Messages: `serialize` bytes for the three Detent requests; reserved fields and control bytes refused.
2. Parser: fixed-length and chunked bodies; split heads at every byte boundary; malformed input;
   EOF framing; conflicting framing; trailers; 101; 1xx skipped and the ninth refused; HEAD, 204,
   304 bodyless; head, field, body and wire limits at their bound and one past it; a sink's chunks
   in order; a callback's and the admission hook's throw rethrown after http-parser returns, with
   the hook called before each fragment is stored.
3. Driver: bytes after a complete response fail with `framing`; EOF framing completes on EOF and a
   cancelled read does not complete it; cancel and deadline mid-read settle the operation first.
4. TLS connect (F1): a client connects and handshakes against the server's stream, and a wrong
   name fails with `Error{trust}`; the server path is untouched.
5. `pending()` (F2): a response followed by a second record in one flight retires at release; an
   Idle connection whose peer sent FIN without close_notify, and one reset, retire at acquire,
   which answers Fresh.
6. Reuse (F3): an extra byte after a keep-alive response fails the exchange and the next acquire
   is Fresh; `retire()` after a body cut short retires; `Connection: close` retires.
7. Lifecycle (F4): every table cell, counters checked by value; `close()` with a lease out;
   destruction after `close()` holds no socket.
8. Executor (F5): an acquire from a second `io_context` throws and changes no counter.
9. Limit 2 (F6): in Detent, a 64 KiB head trickled one byte per read against a ledger with less
   room is refused before the ledger's peak passes its bound.
10. Blocking (F7): `run` on a task scheduler's thread throws `std::logic_error`; its deadline and
    stop end the work on the private loop.
11. Detent: wire bytes unchanged (A4), error classes unchanged (A12), its existing session, relay
    and health tests.

## Cost

Measured on the production paths, current Detent main against the adoption and an A/A copy of
main, `quiet exclusive`, alternating order, per Detent `docs/perf/http-client-adoption.md`:

| Workload | Measures |
| --- | --- |
| W5 open/close over a warm pooled TLS connection | caller CPU and allocations per request; `reuses` > 0 asserted (F11) |
| W5 next with 100K records, raw and zstd | caller CPU per GiB, allocations per GiB (the stream's received-ciphertext copy counts, F10), peak RSS, max owner turn |
| Relay upstream next (blocking, cold TLS) | caller CPU per request, connections |
| Health probe, plain and TLS | caller CPU per request |

The gate is the A/A band; a gap outside it is attributed before adoption, or brought to the owner
with numbers.

## Limits

1. The pool checks pending input when a connection returns and when it is leased again; a peer
   that writes after the check is caught only by the next exchange's parser, which fails it. A TLS
   1.3 server that sends a ticket or KeyUpdate after a response makes `pending()` retire the
   connection (F11): reuse then stops, which the cost workload's `reuses` assertion catches.
2. Header bytes are admitted from the parser's header callbacks as they arrive (F6): a refused
   charge stops the read at that callback, as Detent charges them today. The ledger's bound holds
   throughout the head; the read buffer (1 KiB, then one 16 KiB heap buffer once a read fills it) is the exchange's.
3. No pipelining, no Happy Eyeballs, no DNS: callers pass resolved endpoints.
4. A blocking caller's stop request is observed on its loop, so a step already in OpenSSL finishes.
5. Moving `TlsStream` to reactor changes the server's include, not its behavior; Xapiand rebuilds
   and reruns its http and TLS-required suites at the pin move (msg-911 condition 3).

## Alternatives considered

**Port the candidate onto task.** Keeps the double head scan, the body copy and the POSIX driver;
see "Why not the earlier candidate".

**`asio::ssl::stream` for the client.** Detent uses it today; it keeps two 17 KiB record buffers
(asio `stream_core`) per connection, idle or not, which the server's `TlsStream` was written to
avoid. Two TLS streams in one family is the mixed shape D7 rules out. Consensus peer transport
keeps `asio::ssl::stream` (`admission_join.h`, `session.h`); moving it is a follow-up outside this
quest (F8).

**Charge the head once at headers-complete, or reserve its bound up front.** The first leaves the
ledger without a bound until the head is complete (F6); the second refuses earlier near the bound
for heads that are small. Per-callback admission is today's behavior and exact.

**A client `Request` type.** `http::Request` already holds method, target, headers, body and
keep-alive; a second type duplicates it.

## Status

Building on the quest branches of http, reactor and Detent; lands on their mains together.
