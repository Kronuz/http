// The HTTP/1.1 client over plain TCP (target http::client): Request::serialize's bytes and refusals,
// ResponseParser on every framing it accepts and refuses, at its limits, with a sink, a refusing
// callback and the head admission hook; the driver's exchange against a scripted server, bytes past
// the response, EOF framing, a cut response, cancel and deadline; and run(), which refuses a task
// thread. `client_test [name]` runs one part; none runs all. A failed check prints "FAIL <what>".
#include "http_client.h"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <functional>
#include <optional>
#include <string>
#include <thread>
#include <vector>

using namespace std::chrono_literals;
using http::ResponseParser;
using http::client::Error;
using http::client::Failure;

static int failures = 0;
static void check(bool ok, const char* what) {
	std::printf("%s %s\n", ok ? "ok" : "FAIL", what);
	if (!ok) { ++failures; }
}
template <class F>
static std::optional<Failure> failure_of(F&& f) {
	try {
		f();
	} catch (const Error& e) {
		return e.failure();
	}
	return std::nullopt;
}
template <class F>
static bool refuses(F&& f) {
	try {
		f();
	} catch (const std::invalid_argument&) {
		return true;
	}
	return false;
}
static std::string header(const http::Response& r, std::string_view name) {
	for (const auto& [k, v] : r.headers) {
		if (k == name) { return v; }
	}
	return "<none>";
}
// Feeds all of `bytes`, then EOF when the response is not complete yet.
static http::Response parse(std::string_view bytes, ResponseParser::Limits limits = {}, bool head = false) {
	ResponseParser parser(limits, head);
	const std::size_t consumed = parser.feed(bytes.data(), bytes.size());
	if (!parser.complete()) { parser.eof(); }
	if (consumed != bytes.size()) { throw std::logic_error("bytes left over"); }
	return parser.take();
}

// The session's request; Request is move-only (its extension), so each case builds its own.
static http::Request session_request() {
	http::Request r;
	r.method = "POST";
	r.target = "/v2/distribution/session/next";
	r.headers = {{"Host", "h"}, {"Authorization", "Bearer t"}, {"Content-Type", "application/json"}};
	r.body = "{\"version\":2}";
	return r;
}

static void serialize() {
	http::Request r = session_request();
	check(r.serialize() == "POST /v2/distribution/session/next HTTP/1.1\r\nHost: h\r\nAuthorization: Bearer t\r\n"
						   "Content-Type: application/json\r\nConnection: keep-alive\r\nContent-Length: 13\r\n\r\n{\"version\":2}",
		"serialize: the session request's bytes");
	r.keep_alive = false;
	check(r.serialize().find("\r\nConnection: close\r\nContent-Length: 13\r\n\r\n") != std::string::npos, "serialize: Connection: close");
	http::Request get;
	get.method = "GET";
	get.target = "/v1/health";
	get.headers = {{"Host", "h"}};
	get.keep_alive = false;
	check(get.serialize() == "GET /v1/health HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n", "serialize: a GET has no Content-Length");
	http::Request empty_post = session_request();
	empty_post.body.clear();
	check(empty_post.serialize().find("Content-Length: 0\r\n") != std::string::npos, "serialize: an empty POST says Content-Length: 0");
	for (const char* reserved : {"Connection", "content-length", "Transfer-Encoding", "UPGRADE"}) {
		http::Request bad = session_request();
		bad.headers.emplace_back(reserved, "x");
		check(refuses([&] { (void)bad.serialize(); }), "serialize: a field it writes itself is refused");
	}
	http::Request bad = session_request();
	bad.headers.emplace_back("X-Split", "a\r\nInjected: 1");
	check(refuses([&] { (void)bad.serialize(); }), "serialize: a control byte in a value is refused");
	bad = session_request();
	bad.headers.emplace_back("Bad Name", "x");
	check(refuses([&] { (void)bad.serialize(); }), "serialize: a name that is not a token is refused");
	bad = session_request();
	bad.target = "/a b";
	check(refuses([&] { (void)bad.serialize(); }), "serialize: a target with a space is refused");
	bad = session_request();
	bad.method = "GE T";
	check(refuses([&] { (void)bad.serialize(); }), "serialize: a method that is not a token is refused");
	bad = session_request();
	bad.headers.emplace_back("X-Tab", "a\tb");
	check(!refuses([&] { (void)bad.serialize(); }), "serialize: a tab in a value is allowed");
}

static void framing() {
	const std::string fixed = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-Detent-Session: ab\r\nContent-Length: 5\r\n\r\nhello";
	auto r = parse(fixed);
	check(r.status == 200 && r.body == "hello" && r.content_type == "application/json" && header(r, "x-detent-session") == "ab" &&
			  !r.close,
		"framing: a fixed-length response, names lowered");
	{
		ResponseParser p;
		p.feed(fixed.data(), fixed.size());
		check(p.complete() && p.keep_alive() && p.http_minor() == 1, "framing: complete and keep-alive");
	}
	auto chunked = parse("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n");
	check(chunked.body == "hello world", "framing: a chunked body");
	// Split at every byte boundary, and fed one byte at a time.
	bool every = true;
	for (std::size_t at = 0; at <= fixed.size(); ++at) {
		ResponseParser p;
		p.feed(fixed.data(), at);
		p.feed(fixed.data() + at, fixed.size() - at);
		every = every && p.complete() && p.take().body == "hello";
	}
	check(every, "framing: a response split at every byte boundary");
	{
		ResponseParser p;
		for (char c : fixed) { p.feed(&c, 1); }
		check(p.complete() && header(p.response(), "content-length") == "5", "framing: one byte at a time");
	}
	{
		ResponseParser p;
		const std::string eof_framed = "HTTP/1.1 200 OK\r\n\r\nuntil the end";
		p.feed(eof_framed.data(), eof_framed.size());
		check(!p.complete(), "framing: an EOF-delimited body waits for EOF");
		p.eof();
		check(p.complete() && !p.keep_alive() && p.take().body == "until the end", "framing: EOF completes it, not keep-alive");
	}
	check(failure_of([] { parse("HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhel"); }) == Failure::truncated,
		"framing: EOF inside a fixed-length body is truncated");
	check(failure_of([] { parse("HTTP/1.1 200 OK\r\nContent-Le"); }) == Failure::truncated, "framing: EOF inside the head is truncated");
	{
		ResponseParser p;
		const std::string two = fixed + "HTTP/1.1 200 OK\r\n";
		check(p.feed(two.data(), two.size()) == fixed.size() && p.complete(), "framing: bytes past the response are not consumed");
	}
	auto bodyless = [](std::string status) {
		ResponseParser p;
		const std::string bytes = "HTTP/1.1 " + status + "\r\nContent-Length: 7\r\n\r\n";
		p.feed(bytes.data(), bytes.size());
		return p.complete();
	};
	check(bodyless("204 No Content") && bodyless("304 Not Modified"), "framing: 204 and 304 are bodyless");
	{
		ResponseParser p({}, true);
		const std::string bytes = "HTTP/1.1 200 OK\r\nContent-Length: 7\r\n\r\n";
		p.feed(bytes.data(), bytes.size());
		check(p.complete() && p.keep_alive(), "framing: a HEAD response is bodyless");
	}
	auto informational = [](int n) -> http::Response {
		std::string bytes;
		for (int i = 0; i < n; ++i) { bytes += "HTTP/1.1 100 Continue\r\nX-Early: 1\r\n\r\n"; }
		return parse(bytes + "HTTP/1.1 201 Created\r\nContent-Length: 2\r\n\r\nok");
	};
	auto after_two = informational(2);
	check(after_two.status == 201 && after_two.body == "ok" && header(after_two, "x-early") == "<none>", "framing: 1xx answers are skipped");
	check(!failure_of([&] { informational(8); }) && failure_of([&] { informational(9); }) == Failure::framing,
		"framing: the ninth 1xx answer is refused");
}

static void refusals() {
	auto refused = [](std::string bytes) { return failure_of([&] { parse(bytes); }) == Failure::framing; };
	check(refused("HTTP/1.1 200 OK\r\nContent-Length: 5\r\nContent-Length: 6\r\n\r\nhello"), "refusals: conflicting Content-Length");
	check(refused("HTTP/1.1 200 OK\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n"),
		"refusals: Transfer-Encoding with Content-Length");
	check(refused("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n"),
		"refusals: a second Transfer-Encoding");
	check(refused("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\nhello\r\n0\r\n\r\n"), "refusals: a malformed chunk");
	check(refused("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nX-Trailer: 1\r\n\r\n"), "refusals: trailers");
	check(refused("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n"), "refusals: 101");
	check(refused("HTTP/2.0 200 OK\r\nContent-Length: 0\r\n\r\n"), "refusals: a version other than 1.x");
	check(refused("HTTX/1.1 200 OK\r\n\r\n"), "refusals: malformed input");
	ResponseParser p;
	const std::string bad = "garbage\r\n";
	check(failure_of([&] { p.feed(bad.data(), bad.size()); }) == Failure::framing &&
			  failure_of([&] { p.feed("H", 1); }) == Failure::framing,
		"refusals: a parser that failed takes no more input");
}

static void limits() {
	auto head_with = [](std::size_t value_bytes, std::size_t fields) {
		std::string bytes = "HTTP/1.1 200 OK\r\n";
		for (std::size_t i = 0; i < fields; ++i) { bytes += "x" + std::to_string(1000 + i) + ": v\r\n"; }
		bytes += "x-big: " + std::string(value_bytes, 'b') + "\r\nContent-Length: 0\r\n\r\n";
		return bytes;
	};
	// Fields x1000..: 5 name bytes + 1 value byte each; x-big is 5 + value; content-length 14 + 1.
	const std::size_t head = 5 + 100 + 15;
	ResponseParser::Limits at{.head_bytes = head, .fields = 128};
	check(!failure_of([&] { parse(head_with(100, 0), at); }), "limits: a head at its byte bound");
	at.head_bytes = head - 1;
	check(failure_of([&] { parse(head_with(100, 0), at); }) == Failure::limit, "limits: a head one byte past it");
	check(!failure_of([&] { parse(head_with(1, 126)); }), "limits: 128 fields");
	check(failure_of([&] { parse(head_with(1, 127)); }) == Failure::limit, "limits: 129 fields");
	ResponseParser::Limits body{.body_bytes = 5};
	check(!failure_of([&] { parse("HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello", body); }), "limits: a body at its bound");
	check(failure_of([&] { parse("HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nhello!", body); }) == Failure::limit,
		"limits: a declared body past it, refused at the head");
	check(failure_of([&] { parse("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n6\r\nhello!\r\n0\r\n\r\n", body); }) ==
			  Failure::limit,
		"limits: a chunked body past it");
	const std::string whole = "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello";
	ResponseParser::Limits wire{.wire_bytes = whole.size()};
	check(!failure_of([&] { parse(whole, wire); }), "limits: the wire at its bound");
	wire.wire_bytes = whole.size() - 1;
	check(failure_of([&] { parse(whole, wire); }) == Failure::limit, "limits: the wire one byte past it");
}

struct Collect : http::BodySink {
	std::vector<std::string>* chunks;
	int* ends;
	Collect(std::vector<std::string>* c, int* e) : chunks(c), ends(e) {}
	void write(std::string_view chunk) override { chunks->emplace_back(chunk); }
	void end() override { ++*ends; }
};
struct Refused : std::runtime_error {
	using std::runtime_error::runtime_error;
};

static void callbacks() {
	std::vector<std::string> chunks;
	int ends = 0;
	ResponseParser p;
	int seen = 0;
	p.set_headers_callback([&](const http::Response& r) -> std::unique_ptr<http::BodySink> {
		seen = r.status;
		return std::make_unique<Collect>(&chunks, &ends);
	});
	const std::string bytes = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\none\r\n3\r\ntwo\r\n0\r\n\r\n";
	p.feed(bytes.data(), bytes.size());
	const auto r = p.take();
	check(seen == 200 && chunks == std::vector<std::string>{"one", "two"} && ends == 1 && r.body.empty(),
		"callbacks: a sink takes the body in order, nothing buffered");
	ResponseParser refusing;
	refusing.set_headers_callback([](const http::Response&) -> std::unique_ptr<http::BodySink> { throw Refused("no"); });
	bool caught = false;
	try {
		refusing.feed(bytes.data(), bytes.size());
	} catch (const Refused&) {
		caught = true;
	}
	check(caught && !refusing.complete(), "callbacks: the headers callback's exception, rethrown as itself");
	// The admission hook: each fragment before it is stored, and field_bytes per field.
	std::vector<std::size_t> charges;
	ResponseParser admitted;
	admitted.set_head_admission([&](std::size_t n) { charges.push_back(n); });
	const std::string head = "HTTP/1.1 204 No Content\r\nAb: cde\r\nF: g\r\n\r\n";
	admitted.feed(head.data(), head.size());
	check(charges == std::vector<std::size_t>{2, 3, ResponseParser::field_bytes, 1, 1, ResponseParser::field_bytes},
		"callbacks: the hook is charged each fragment and field_bytes per field");
	ResponseParser stopped;
	std::size_t total = 0;
	stopped.set_head_admission([&](std::size_t n) {
		if (total + n > 4) { throw Refused("ledger"); }
		total += n;
	});
	caught = false;
	try {
		stopped.feed(head.data(), head.size());
	} catch (const Refused&) {
		caught = true;
	}
	check(caught && total == 2 && stopped.response().headers.empty(), "callbacks: a refusing hook stops before the fragment is stored");
	// Trickled one byte at a time, the hook refuses at the byte that passes its bound.
	ResponseParser trickled;
	std::size_t charged = 0, fed = 0;
	trickled.set_head_admission([&](std::size_t n) {
		if (charged + n > 100) { throw Refused("ledger"); }
		charged += n;
	});
	const std::string big = "HTTP/1.1 200 OK\r\nX-Big: " + std::string(65000, 'b') + "\r\n\r\n";
	caught = false;
	try {
		for (; fed < big.size(); ++fed) { trickled.feed(big.data() + fed, 1); }
	} catch (const Refused&) {
		caught = true;
	}
	check(caught && charged <= 100 && fed < 17 + 7 + 100, "callbacks: a trickled head is refused at the byte past the bound");
}

// A one-connection server on its own thread: reads one request, writes `reply`, then closes, or
// with `hold` waits until released first. `request` is what it read.
struct Server {
	asio::io_context io;
	asio::ip::tcp::acceptor acceptor{io, {asio::ip::address_v4::loopback(), 0}};
	std::string request;
	std::atomic<bool> released{false};
	std::thread thread;
	Server(std::string reply, bool hold = false) {
		thread = std::thread([this, reply, hold] {
			asio::error_code ignored;
			auto socket = acceptor.accept();
			char buffer[4096];
			std::size_t body = 0;
			while (request.find("\r\n\r\n") == std::string::npos || request.size() < request.find("\r\n\r\n") + 4 + body) {
				const std::size_t n = socket.read_some(asio::buffer(buffer), ignored);
				if (!n) { break; }
				request.append(buffer, n);
				if (const auto at = request.find("Content-Length: "); at != std::string::npos) { body = std::stoul(request.substr(at + 16)); }
			}
			asio::write(socket, asio::buffer(reply), ignored);
			while (hold && !released) { std::this_thread::sleep_for(5ms); }
			socket.shutdown(asio::ip::tcp::socket::shutdown_both, ignored);
		});
	}
	~Server() { finish(); }
	// Lets it close and waits for it: `request` is complete after this.
	void finish() {
		released = true;
		if (thread.joinable()) { thread.join(); }
	}
	asio::ip::tcp::endpoint endpoint() const { return acceptor.local_endpoint(); }
};
// One exchange through run(): connect, write `wire`, read the response into `parser`.
static void fetch(const asio::ip::tcp::endpoint& at, const std::string& wire, ResponseParser& parser,
	std::chrono::milliseconds timeout = 2s, const task::cancel_token& stop = {}) {
	auto work = [&](task::asio_scheduler& scheduler, task::cancel_token token) -> task::task<void> {
		auto socket = co_await http::client::connect(scheduler.executor(), at, token);
		co_await http::client::exchange(socket, wire, parser, token);
	};
	http::client::run<void>(std::chrono::steady_clock::now() + timeout, stop, work);
}
static std::string wire() {
	http::Request r;
	r.method = "POST";
	r.target = "/x";
	r.headers = {{"Host", "h"}};
	r.body = "body";
	return r.serialize();
}

static void driver() {
	{
		Server server("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
		ResponseParser parser;
		fetch(server.endpoint(), wire(), parser);
		check(parser.complete() && parser.keep_alive() && parser.response().body == "ok", "driver: an exchange");
		server.finish();
		check(server.request == wire(), "driver: the request's bytes are the serialized wire");
	}
	{
		Server server("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nokX");
		ResponseParser parser;
		check(failure_of([&] { fetch(server.endpoint(), wire(), parser); }) == Failure::framing && parser.complete(),
			"driver: a byte past the response fails the exchange");
	}
	{
		Server server("HTTP/1.1 200 OK\r\n\r\nto the end");
		ResponseParser parser;
		fetch(server.endpoint(), wire(), parser);
		check(parser.complete() && !parser.keep_alive() && parser.response().body == "to the end", "driver: EOF completes EOF framing");
	}
	{
		Server server("HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nhalf");
		ResponseParser parser;
		check(failure_of([&] { fetch(server.endpoint(), wire(), parser); }) == Failure::truncated, "driver: a response cut short");
	}
	{
		Server server("HTTP/1.1 200 OK\r\n\r\npartial", true);
		ResponseParser parser;
		const auto start = std::chrono::steady_clock::now();
		check(failure_of([&] { fetch(server.endpoint(), wire(), parser, 100ms); }) == Failure::deadline && !parser.complete(),
			"driver: the deadline mid-read fails it, and never completes EOF framing");
		check(std::chrono::steady_clock::now() - start < 1500ms, "driver: the deadline ends it promptly");
	}
	{
		Server server("HTTP/1.1 200 OK\r\n\r\npartial", true);
		ResponseParser parser;
		task::cancel_source stop;
		std::thread stopper([&] {
			std::this_thread::sleep_for(100ms);
			stop.request();
		});
		const auto failure = failure_of([&] { fetch(server.endpoint(), wire(), parser, 10s, stop.token()); });
		stopper.join();
		check(failure == Failure::truncated && !parser.complete(), "driver: a stop from another thread cancels the read");
	}
	{
		asio::io_context io;
		asio::ip::tcp::acceptor closed(io, {asio::ip::address_v4::loopback(), 0});
		const auto at = closed.local_endpoint();
		closed.close();
		ResponseParser parser;
		bool system_error = false;
		try {
			fetch(at, wire(), parser);
		} catch (const asio::system_error&) {
			system_error = true;
		}
		check(system_error, "driver: a refused connect is asio::system_error");
	}
}

static void blocking() {
	auto value = [](task::asio_scheduler&, task::cancel_token) -> task::task<int> { co_return 42; };
	check(http::client::run<int>(std::chrono::steady_clock::now() + 1s, {}, value) == 42, "blocking: run returns the work's value");
	asio::io_context io;
	task::asio_scheduler scheduler(io.get_executor());
	bool logic_error = false, ran = false;
	auto nested = [&]() -> task::task<void> {
		try {
			ran = http::client::run<int>(std::chrono::steady_clock::now() + 1s, {}, value) == 42;
		} catch (const std::logic_error&) {
			logic_error = true;
		}
		co_return;
	};
	task::spawn(task::scheduler_ref::of(scheduler), nested(), [](std::exception_ptr) {});
	io.run();
	check(logic_error && !ran, "blocking: run on a task scheduler's thread throws std::logic_error");
}

int main(int argc, char** argv) {
	const std::pair<const char*, void (*)()> parts[] = {{"serialize", serialize}, {"framing", framing}, {"refusals", refusals},
		{"limits", limits}, {"callbacks", callbacks}, {"driver", driver}, {"blocking", blocking}};
	for (const auto& [name, part] : parts) {
		if (argc < 2 || std::strcmp(argv[1], name) == 0) { part(); }
	}
	std::printf("%s\n", failures ? "FAILED" : "PASSED");
	return failures ? 1 : 0;
}
