> Status: DRAFT (2026-12-07), designing; asks for the Xapiand lead's agreement on the API and a
> design check of the pool lifecycle before code lands on any main. Quest `http-client-adoption`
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
2. **Driver.** One `task::task` exchange over any Asio stream: connect, write the request, read
   until the parser completes, under the caller's cancel token. A blocking caller runs the same
   task on a private `io_context`; there is no second driver.
3. **TLS.** http's `detail::TlsStream` moves to reactor as `reactor::tls::Stream`, so the server and
   the client share one TLS stream, and gains `pending()` for reuse checks.
4. **Pool.** A fixed-capacity, single-executor pool of verified connections keyed by endpoint,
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

Its tests are the source for the qualification list below; its code is not.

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
| `ResponseParser(Limits, bool head_request = false)` | Limits: head bytes (65,536), fields (128), buffered body bytes, wire bytes |
| `set_headers_callback(fn)` | `fn(const Response&) -> std::unique_ptr<BodySink>`: validate the head (throw to refuse), return a sink to stream the body, or null to buffer it |
| `feed(data, n) -> consumed` | Callback exceptions are caught and rethrown after http-parser returns, never thrown through its frames |
| `eof()` | Ends an EOF-delimited body; otherwise throws `truncated` |
| `complete()`, `keep_alive()`, `take() -> Response` | `keep_alive()` is http-parser's verdict and false for EOF framing |

It refuses what Detent's three clients refuse between them: a version other than 1.x, 101 and
upgrades, trailers, duplicate Transfer-Encoding, and anything http-parser rejects in strict mode
(conflicting or repeated Content-Length, Transfer-Encoding with Content-Length, malformed chunks).
1xx responses are skipped, at most 8. HEAD, 204 and 304 are bodyless. Header names are lowered
once, as Detent does today.

### Driver

```cpp
namespace http::client {
task::task<void> connect(asio::ip::tcp::socket&, const asio::ip::tcp::endpoint&, task::cancel_token);
task::task<void> connect(reactor::tls::Stream&, const asio::ip::tcp::endpoint&, task::cancel_token); // + verify
template <class Stream>
task::task<void> exchange(Stream&, std::string_view wire, ResponseParser&, task::cancel_token);
}
```

`exchange` writes the wire bytes, then reads 16 KiB at a time into a frame-held buffer and feeds
the parser until it completes; a read error or EOF before completion goes to `eof()`. Every await
is `task::await_asio` with the caller's token, whose cancellation completes the original
operation before the frame resumes: buffers, stream and parser outlive the operation, which is
the authentic-settlement property EX-2 asks for. Deadlines are the caller's `task::deadline`,
one absolute expiry across connect, handshake, write and reads. TLS `connect` fails with
`Failure::trust` when `SSL_get_verify_result` is not `X509_V_OK`.

A blocking caller spawns the task on a private `io_context` and runs it, as Detent's
`run_until_done` does; a `std::stop_token` posts the token's request onto that loop.

### Errors

| What | Thrown | Detent maps it to (unchanged) |
| --- | --- | --- |
| Framing, limits | `http::client::Error{Failure::framing / limit}` | `std::invalid_argument` in the session decoder; `UpstreamUnavailable` in the relay |
| Response cut short | `Error{Failure::truncated}` | `SourceUnavailableError` ("closed before complete response") |
| Certificate or name | `Error{Failure::trust}` | `SourceTrustError` |
| Socket, TLS record | `asio::system_error` | Deadline expired: `SourceUnavailableError`; else rethrown |
| Head refused by the callback | The callback's exception | Itself |
| Pool full | `Error{Failure::pressure}` | `SourceUnavailableError` |

Well-formed statuses are values, never errors; session and schema errors stay in Detent.

### TLS in reactor

`reactor::tls::Stream` is http's current `TlsStream`, unchanged except for the name and one
method: `pending()` is true when OpenSSL holds decrypted bytes (`SSL_pending`), the BIO holds
received bytes, or the socket has bytes available. The server's handshake classifier stays in
http. Contexts come from `reactor::tls::configure()` and names from `bind_hostname()`, as today.

### Pool

```cpp
template <class Allocator = std::allocator<std::byte>> class Pool;   // shared_ptr-owned
struct Key { asio::ip::tcp::endpoint endpoint; std::shared_ptr<asio::ssl::context> tls;
             std::array<unsigned char, 32> binding; std::string hostname; };
Pool::Lease Pool::acquire(const Key&);            // throws Error{pressure} when every entry is leased
task::task<void> Lease::connect(task::cancel_token); // no-op once connected and verified
reactor::tls::Stream& Lease::stream();
void Lease::reusable(bool);                       // default false: the lease retires on release
PoolStats Pool::stats() const;                    // connects, handshakes, reuse_attempts, reuses,
                                                  // retirements, pressure, live, leased, peak_live
```

The binding carries the caller's credential partition (Detent hashes hostname and token), so a
connection authenticated for one token is never leased to another. A lease holds the pool alive.
Entries are allocated with the caller's allocator, so Detent keeps charging them to its ledger.

| State \ event | acquire, key matches | acquire, no match | `connect` succeeds | release, reusable | release, not reusable or failed |
| --- | --- | --- | --- | --- | --- |
| Empty | - | Fresh if no Idle match; `live`+1, `leased`+1 | - | - | - |
| Fresh (leased, unconnected) | not offered | - | Leased; `connects`+1, `handshakes`+1 | Retire: a never-verified entry is not kept | Retire; `retirements`+1 → Empty |
| Leased (verified) | not offered | - | no-op | `pending()`: Retire; else Idle (`reuses`+1 if it was reused) | Retire → Empty |
| Idle (verified) | `pending()`: Retire and keep looking; else Leased, `reuse_attempts`+1 | Evicted for a Fresh entry when no slot is Empty | - | - | - |
| any, pool destroyed | Leases hold the pool; Idle sockets close | | | | |

A lookup answers the first Idle match, else a Fresh entry in the first Empty slot, else in an
evicted Idle slot, else `pressure`. There is no waiter list. Reuse needs a complete response,
`keep_alive()`, the caller's `reusable(true)` after it accepts the body, and no pending input
at release and again at acquire; anything else retires the connection, so a late failure never
returns a poisoned connection to the pool.

### Targets

| Target | Needs | Fetches |
| --- | --- | --- |
| `http::http` (server, `HTTP_BUILD_SERVER`, default ON) | as today | radix-router, compressors, http-parser, Asio, task, reactor |
| `http::client` (`HTTP_BUILD_CLIENT`, default ON) | messages, parser, driver, plain connect | http-parser, Asio, task |
| `http::client_tls` | `http::client`, `reactor::tls`, pool | + reactor, OpenSSL 3 |

`http_message.h`, `http_handler.h`'s `BodySink` and the parser stay header-only and shared by both
halves; the client headers include no server header.

## Detent adoption

| Deleted from Detent | Replaced by |
| --- | --- |
| `connection_cache.cc`, `connection_cache_internal.hh` (the cache, its lease, its binding hash's use) | `http::client::Pool` |
| `namespace_session.cc`: http-parser settings, header map, header admission, read loop, connect and handshake | `ResponseParser` + a frames `BodySink`; `Pool::Lease`; `exchange` |
| `http_upstream.cc`: `attempt()`, its `run_one_until` stepping, its parser | `exchange` on a private loop |
| `https_client.hh`: `exchange_health`, `fetch_health`, `fetch_plain_health` | `connect` + `exchange`; `https_health`/`http_health` stay as two-line adapters |
| `detent_delivery_http`'s and `detent-relay`'s direct http-parser links | `http::client` |

Detent keeps request bodies, header validation of its own media types, session semantics, the
frames decoder, ledger charges and error classes. `FramesResponseDecoder` keeps its public
`feed`/`eof`/`done`/`reusable` so its wire tests stand.

## Cost

Measured on the production paths, current Detent main against the adoption and an A/A copy of
main, `quiet exclusive`, alternating order, per Detent `docs/perf/http-client-adoption.md`:

| Workload | Measures |
| --- | --- |
| W5 open/close over a warm pooled TLS connection | caller CPU and allocations per request |
| W5 next with 100K records, raw and zstd | caller CPU per GiB, peak RSS, max owner turn |
| Relay upstream next (blocking, cold TLS) | caller CPU per request, connections |
| Health probe, plain and TLS | caller CPU per request |

The gate is the A/A band; a gap outside it is attributed before adoption, or brought to the owner
with numbers.

## Limits

1. The pool checks pending input when a connection returns and when it is leased again; a peer
   that writes after the check is caught only by the next exchange's parser, which fails it.
2. Header bytes are allocated as they arrive (bounded by `Limits`) and Detent charges them to its
   ledger at headers-complete, not per callback as today: a refused charge is seen after at most
   64 KiB per in-flight exchange. Silent unless the ledger is near its bound.
3. No pipelining, no Happy Eyeballs, no DNS: callers pass resolved endpoints.
4. A blocking caller's stop request is observed on its loop, so a step already in OpenSSL finishes.
5. Moving `TlsStream` to reactor changes the server's include, not its behavior; Xapiand rebuilds.

## Alternatives considered

**Port the candidate onto task.** Keeps the double head scan, the body copy and the POSIX driver;
see "Why not the earlier candidate".

**`asio::ssl::stream` for the client.** Detent uses it today; it keeps two 17 KiB record buffers
(asio `stream_core`) per connection, idle or not, which the server's `TlsStream` was written to avoid. Two TLS streams in one
family is the mixed shape D7 rules out.

**A client `Request` type.** `http::Request` already holds method, target, headers, body and
keep-alive; a second type duplicates it.

## Status

Designed, not built. Wanted from review:

1. The Xapiand lead: the API (Request::serialize, ResponseParser, `http::client`, `reactor::tls::Stream`) and the CMake split.
2. The pool lifecycle table: states, events and what a lookup answers.
3. Whether charging header bytes at headers-complete (Limit 2) is acceptable for the ledger.
