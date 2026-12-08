// What one HTTPS exchange allocates, counted by value per phase of a session open (the request, the
// parser, connect and handshake, the exchange, the parsed response, run()'s own loop) against a TLS
// server on another thread, so only the client thread's operator new counts. `client_alloc_test
// sites` also prints every allocation of the last run with its call stack.
#include "client_tls_server.h"

#include <execinfo.h>

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <future>
#include <new>
#include <string>
#include <thread>

using http::ResponseParser;

namespace counting {
enum Phase { idle, request, parser, connect, exchange, take, loop, phases };
constexpr const char* names[phases] = {"idle", "request", "parser", "connect", "exchange", "take", "run"};

struct Stat {
	std::size_t allocs, bytes, largest;
};
struct Event {
	std::size_t size;
	int phase, depth;
	void* frames[12];
};
constexpr std::size_t kEvents = 512;

thread_local Phase current = idle;
thread_local Stat stats[phases];
thread_local Event events[kEvents];
thread_local std::size_t recorded;

inline void* allocate(std::size_t n) {
	void* p = std::malloc(n ? n : 1);
	if (current != idle) {
		const Phase at = current;
		current = idle;
		Stat& s = stats[at];
		++s.allocs;
		s.bytes += n;
		if (n > s.largest) { s.largest = n; }
		if (recorded < kEvents) {
			Event& e = events[recorded++];
			e.size = n;
			e.phase = at;
			e.depth = ::backtrace(e.frames, 12);
		}
		current = at;
	}
	return p;
}

// Counts the thread's allocations into `phase` for its lifetime, then back to the enclosing phase.
struct Scope {
	Phase before;
	explicit Scope(Phase p) : before(current) { current = p; }
	~Scope() { current = before; }
};

inline void clear() {
	std::memset(stats, 0, sizeof stats);
	recorded = 0;
}
}  // namespace counting

void* operator new(std::size_t n) {
	if (void* p = counting::allocate(n)) { return p; }
	throw std::bad_alloc();
}
void* operator new[](std::size_t n) {
	if (void* p = counting::allocate(n)) { return p; }
	throw std::bad_alloc();
}
void operator delete(void* p) noexcept { std::free(p); }
void operator delete[](void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }
void operator delete[](void* p, std::size_t) noexcept { std::free(p); }

static int failures = 0;
static void check(bool ok, const char* what) {
	std::printf("%s %s\n", ok ? "ok" : "FAIL", what);
	if (!ok) { ++failures; }
}

using counting::Scope;
using Pool = http::client::Pool<>;

// The bound on the bytes one open allocates on the client thread.
constexpr double kOpenBytes = 8192;
// client::exchange's read buffers (docs/design/client.md): the frame's first, the heap's once a read fills it.
constexpr std::size_t kHeadRead = 1024, kBulkRead = 16384;

// One session open as Detent makes it: the request, a parser, a verified TLS connect and one exchange
// (no pool), then the parsed response.
static void open(Server& server, Contexts& contexts) {
	std::string wire;
	{
		Scope scope(counting::request);
		http::Request r;
		r.method = "POST";
		r.target = "/open";
		r.headers = {{"Host", "localhost"}, {"Authorization", "Bearer token"}, {"Content-Type", "application/json"}};
		r.keep_alive = false;
		r.body = "{}";
		wire = r.serialize();
	}
	std::optional<ResponseParser> parser;
	{
		Scope scope(counting::parser);
		parser.emplace(http::ResponseParser::Limits{.head_bytes = 65536, .fields = 128});
	}
	{
		Scope scope(counting::loop);
		http::client::run<void>(std::chrono::steady_clock::now() + std::chrono::seconds(5), {},
			[&](task::asio_scheduler& scheduler, task::cancel_token token) -> task::task<void> {
				std::optional<reactor::tls::Stream> stream;
				{
					Scope scope(counting::connect);
					stream.emplace(co_await http::client::connect(scheduler.executor(), server.endpoint(), *contexts.client, "localhost", token));
				}
				Scope scope(counting::exchange);
				co_await http::client::exchange(*stream, wire, *parser, token);
			});
	}
	{
		Scope scope(counting::take);
		auto response = parser->take();
		if (response.body != "ok") { std::fprintf(stderr, "unexpected body\n"); }
	}
}

// The same open over a warm pooled connection, nested as Detent's session open is: a root task awaits a
// task that leases, connects and exchanges, on the caller's loop (the server is on its own thread).
struct Client {
	asio::io_context io;
	task::asio_scheduler scheduler{io.get_executor()};
	std::shared_ptr<Pool> pool = Pool::make(io.get_executor(), 1);
	http::client::Key key;
	Client(Server& server, Contexts& contexts) : key{server.endpoint(), contexts.client, {}, "localhost"} { key.binding[0] = 1; }
	~Client() {
		pool->close();
		io.restart();
		io.run();
	}
	task::task<void> layer(const std::string& wire, ResponseParser& parser) {
		task::deadline<task::asio_scheduler> deadline(scheduler, std::chrono::steady_clock::now() + std::chrono::seconds(30));
		auto lease = pool->acquire(key, io.get_executor());
		co_await lease.connect(deadline.token());
		co_await lease.exchange(wire, parser, deadline.token());
	}
	task::task<void> root(const std::string& wire, ResponseParser& parser) { co_await layer(wire, parser); }
	// One request on a warm lease, the exchange alone.
	void exchange(const std::string& wire, ResponseParser& parser) {
		std::exception_ptr failure;
		bool done = false;
		io.restart();
		task::spawn(task::scheduler_ref::of(scheduler), root(wire, parser), [&](std::exception_ptr e) {
			failure = e;
			done = true;
		});
		while (!done) { io.run_one(); }
		if (failure) { std::rethrow_exception(failure); }
	}
	void open() {
		std::string wire;
		{
			Scope scope(counting::request);
			http::Request r;
			r.method = "POST";
			r.target = "/open";
			r.headers = {{"Host", "localhost"}, {"Authorization", "Bearer token"}, {"Content-Type", "application/json"}};
			r.body = "{}";
			wire = r.serialize();
		}
		std::optional<ResponseParser> parser;
		{
			Scope scope(counting::parser);
			parser.emplace(http::ResponseParser::Limits{.head_bytes = 65536, .fields = 128});
		}
		{
			Scope scope(counting::exchange);
			std::exception_ptr failure;
			bool done = false;
			io.restart();
			task::spawn(task::scheduler_ref::of(scheduler), root(wire, *parser), [&](std::exception_ptr e) {
				failure = e;
				done = true;
			});
			while (!done) { io.run_one(); }
			if (failure) { std::rethrow_exception(failure); }
		}
		Scope scope(counting::take);
		auto response = parser->take();
		if (response.body != "ok") { std::fprintf(stderr, "unexpected body\n"); }
	}
};

// Runs `op` warm times unmeasured, then `runs` times measured; prints the per-phase means, and with
// `sites` the stacks of the last run's allocations. Returns the mean bytes per run and the largest
// single allocation.
struct Measured {
	double bytes;
	std::size_t largest;
};
template <class Op>
static Measured measure(const char* label, bool sites, Op&& op) {
	constexpr int warm = 5, runs = 20;
	for (int i = 0; i < warm; ++i) { op(); }
	counting::Stat total[counting::phases] = {};
	for (int i = 0; i < runs; ++i) {
		counting::clear();
		op();
		for (int p = 1; p < counting::phases; ++p) {
			total[p].allocs += counting::stats[p].allocs;
			total[p].bytes += counting::stats[p].bytes;
			if (counting::stats[p].largest > total[p].largest) { total[p].largest = counting::stats[p].largest; }
		}
	}
	std::size_t all_allocs = 0, all_bytes = 0, largest = 0;
	for (int p = 1; p < counting::phases; ++p) {
		all_allocs += total[p].allocs;
		all_bytes += total[p].bytes;
		if (total[p].largest > largest) { largest = total[p].largest; }
		std::printf("%s phase %-8s %7.1f allocs %9.1f bytes per open, largest %zu\n", label, counting::names[p], double(total[p].allocs) / runs,
			double(total[p].bytes) / runs, total[p].largest);
	}
	std::printf("%s phase %-8s %7.1f allocs %9.1f bytes per open\n", label, "total", double(all_allocs) / runs, double(all_bytes) / runs);
	if (sites) {
		for (std::size_t i = 0; i < counting::recorded; ++i) {
			const auto& e = counting::events[i];
			std::printf("%s site %s %zu\n", label, counting::names[e.phase], e.size);
			char** symbols = ::backtrace_symbols(e.frames, e.depth);
			for (int d = 1; d < e.depth && d < 8; ++d) { std::printf("    %s\n", symbols[d]); }
			std::free(symbols);
		}
	}
	return {double(all_bytes) / runs, largest};
}

// The server's next answer: `total` bytes in all, a head and a Content-Length body, whose bytes it returns.
static std::string reply_of(Server& server, asio::io_context& server_io, std::size_t total) {
	std::size_t size = 0;
	for (std::size_t digits = 1; digits < 8; ++digits) {
		size = total - 37 - digits;
		if (std::to_string(size).size() == digits) { break; }
	}
	std::string body(size, 'x');
	for (std::size_t i = 0; i < size; ++i) { body[i] = char('a' + i % 26); }
	std::promise<void> queued;
	asio::post(server_io, [&] {
		server.script.push_back({"HTTP/1.1 200 OK\r\nContent-Length: " + std::to_string(size) + "\r\n\r\n" + body});
		queued.set_value();
	});
	queued.get_future().wait();
	return body;
}

// A response of each size through the pooled path arrives whole, whichever side of the head buffer it
// falls on; one longer than the head buffer reads on through the bulk buffer, one that fits never allocates it.
static void sizes(Server& server, asio::io_context& server_io, Client& client) {
	http::Request r;
	r.method = "POST";
	r.target = "/x";
	r.headers = {{"Host", "localhost"}};
	r.body = "{}";
	const std::string wire = r.serialize();
	for (const std::size_t total : {std::size_t(60), kHeadRead - 1, kHeadRead, kHeadRead + 1,
		std::size_t(3000), kBulkRead + 500, std::size_t(100000)}) {
		const std::string want = reply_of(server, server_io, total);
		ResponseParser parser;
		counting::clear();
		{
			Scope scope(counting::exchange);
			client.exchange(wire, parser);
		}
		char what[96];
		std::snprintf(what, sizeof what, "a %zu byte response arrives whole", total);
		check(parser.complete() && parser.response().body == want, what);
		const bool spilled = counting::stats[counting::exchange].largest >= kBulkRead;
		std::snprintf(what, sizeof what, "a %zu byte response %s the bulk buffer", total, total > kHeadRead ? "reads through" : "never needs");
		check(spilled == (total > kHeadRead), what);
	}
}

int main(int argc, char** argv) {
	const bool sites = argc > 1 && std::string(argv[1]) == "sites";
	Contexts contexts;
	asio::io_context server_io;
	auto guard = asio::make_work_guard(server_io);
	Server server(server_io, contexts);
	std::thread thread([&] { server_io.run(); });

	const Measured fresh = measure("fresh", sites, [&] { open(server, contexts); });
	{
		Client client(server, contexts);
		const Measured pooled = measure("pooled", sites, [&] { client.open(); });
		check(pooled.largest < kBulkRead, "a pooled open allocates no block of the bulk size");
		check(pooled.bytes < kOpenBytes, "a pooled open allocates under its bound");
		sizes(server, server_io, client);
	}
	check(fresh.largest < kBulkRead, "a fresh open allocates no block of the bulk size");
	check(fresh.bytes < kOpenBytes, "a fresh open allocates under its bound");

	asio::post(server_io, [&] { server.stop(); });
	guard.reset();
	thread.join();
	return failures ? 1 : 0;
}
