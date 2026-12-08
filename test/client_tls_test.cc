// The HTTPS client and its pool (target http::client_tls) against a scripted TLS server on the same
// loop: a client stream is built after TCP connect and a wrong name fails with Error{trust} (F1);
// a record read ahead behind the response retires the connection at release, and an Idle
// connection whose peer closed or reset it retires at the acquire that finds it, which answers
// Fresh (F2); bytes past the response fail the exchange and the exchange alone decides reuse (F3);
// every cell of docs/design/client.md's lifecycle table, counters checked by value, close() and
// destruction (F4); an acquire from another executor throws and counts nothing (F5).
// `client_tls_test [name]` runs one part; none runs all. A failed check prints "FAIL <what>".
#include "http_client_tls.h"

#include <openssl/evp.h>
#include <openssl/x509v3.h>

#include <chrono>
#include <cstdio>
#include <cstring>
#include <deque>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

using namespace std::chrono_literals;
using http::ResponseParser;
using http::client::Error;
using http::client::Failure;
using Pool = http::client::Pool<>;

static int failures = 0;
static void check(bool ok, const char* what) {
	std::printf("%s %s\n", ok ? "ok" : "FAIL", what);
	if (!ok) { ++failures; }
}

// A server context with a fresh self-signed certificate for localhost and no tickets after the
// handshake (as reactor::tls::server_context), and a client context that trusts it.
struct Contexts {
	asio::ssl::context server{asio::ssl::context::tls};
	std::shared_ptr<asio::ssl::context> client = std::make_shared<asio::ssl::context>(asio::ssl::context::tls);
	Contexts() {
		EVP_PKEY* key = EVP_EC_gen("P-256");
		X509* x = X509_new();
		X509_set_version(x, 2);
		ASN1_INTEGER_set(X509_get_serialNumber(x), 1);
		X509_gmtime_adj(X509_getm_notBefore(x), 0);
		X509_gmtime_adj(X509_getm_notAfter(x), 3600);
		X509_set_pubkey(x, key);
		X509_NAME* name = X509_NAME_new();
		X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char*>("localhost"), -1, -1, 0);
		X509_set_subject_name(x, name);
		X509_set_issuer_name(x, name);
		X509_NAME_free(name);
		X509V3_CTX v3;
		X509V3_set_ctx_nodb(&v3);
		X509V3_set_ctx(&v3, x, x, nullptr, nullptr, 0);
		X509_EXTENSION* san = X509V3_EXT_conf(nullptr, &v3, "subjectAltName", "DNS:localhost,IP:127.0.0.1");
		X509_add_ext(x, san, -1);
		X509_EXTENSION_free(san);
		X509_sign(x, key, EVP_sha256());
		SSL_CTX_use_certificate(server.native_handle(), x);
		SSL_CTX_use_PrivateKey(server.native_handle(), key);
		SSL_CTX_set_num_tickets(server.native_handle(), 0);
		X509_STORE_add_cert(SSL_CTX_get_cert_store(client->native_handle()), x);
		client->set_verify_mode(asio::ssl::verify_peer);
		X509_free(x);
		EVP_PKEY_free(key);
	}
};

const std::string ok_reply = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok";

// A TLS server on the test's loop. Each request (a head and its Content-Length body) is answered
// with the next scripted list of records, written at once with SSL_write, or with one "ok" record
// when the script is empty. Its sockets are TCP_NODELAY, so the records leave in one flight: Nagle
// would hold a second small record until the client's (delayed) ACK of the first, as Linux does.
// `last` is the newest connection.
struct Server {
	struct Connection : std::enable_shared_from_this<Connection> {
		Server* server;
		reactor::tls::Stream stream;
		std::string in;
		char buffer[4096];
		int requests = 0;
		Connection(Server* s, asio::ip::tcp::socket socket) : server(s), stream(std::move(socket), s->contexts.server) {}
		void start() {
			stream.async_handshake(asio::ssl::stream_base::server, [self = shared_from_this()](asio::error_code e) {
				if (!e) { self->read(); }
			});
		}
		void read() {
			stream.async_read_some(asio::buffer(buffer), [self = shared_from_this()](asio::error_code e, std::size_t n) {
				if (e) { return; }
				self->in.append(self->buffer, n);
				self->answer();
				self->read();
			});
		}
		void answer() {
			for (;;) {
				const auto end = in.find("\r\n\r\n");
				if (end == std::string::npos) { return; }
				std::size_t body = 0;
				if (const auto at = in.find("Content-Length: "); at != std::string::npos && at < end) { body = std::stoul(in.substr(at + 16)); }
				if (in.size() < end + 4 + body) { return; }
				in.erase(0, end + 4 + body);
				++requests;
				std::vector<std::string> records{ok_reply};
				if (!server->script.empty()) {
					records = std::move(server->script.front());
					server->script.pop_front();
				}
				for (const auto& record : records) { ::SSL_write(stream.native_handle(), record.data(), static_cast<int>(record.size())); }
			}
		}
		void close(bool reset) {
			asio::error_code ignored;
			if (reset) { stream.lowest_layer().set_option(asio::socket_base::linger(true, 0), ignored); }
			stream.lowest_layer().close(ignored);
		}
	};
	asio::io_context& io;
	Contexts& contexts;
	asio::ip::tcp::acceptor acceptor;
	std::deque<std::vector<std::string>> script;
	std::vector<std::shared_ptr<Connection>> connections;
	Server(asio::io_context& context, Contexts& c) : io(context), contexts(c), acceptor(context, {asio::ip::address_v4::loopback(), 0}) { accept(); }
	void accept() {
		acceptor.async_accept([this](asio::error_code e, asio::ip::tcp::socket socket) {
			if (e) { return; }
			socket.set_option(asio::ip::tcp::no_delay(true));
			connections.push_back(std::make_shared<Connection>(this, std::move(socket)));
			connections.back()->start();
			accept();
		});
	}
	Connection& last() { return *connections.back(); }
	asio::ip::tcp::endpoint endpoint() const { return acceptor.local_endpoint(); }
	void stop() {
		asio::error_code ignored;
		acceptor.close(ignored);
		for (auto& c : connections) { c->close(false); }
	}
};

// The loop, its scheduler, the server and a pool of `capacity`, torn down in order.
struct Fixture {
	Contexts contexts;
	asio::io_context io;
	task::asio_scheduler scheduler{io.get_executor()};
	Server server{io, contexts};
	std::shared_ptr<Pool> pool;
	explicit Fixture(std::size_t capacity = 2) : pool(Pool::make(io.get_executor(), capacity)) {}
	~Fixture() {
		if (pool) { pool->close(); }
		pool.reset();
		server.stop();
		io.restart();
		io.run();
	}
	http::client::Key key(std::string hostname = "localhost") {
		http::client::Key k{server.endpoint(), contexts.client, {}, std::move(hostname)};
		k.binding[0] = 1;
		return k;
	}
	// Runs `work` on the loop until it ends; rethrows its exception.
	void run(std::function<task::task<void>()> work) {
		std::exception_ptr failure;
		bool done = false;
		task::spawn(task::scheduler_ref::of(scheduler), work(), [&](std::exception_ptr e) {
			failure = e;
			done = true;
		});
		io.restart();
		while (!done) { io.run_one(); }
		if (failure) { std::rethrow_exception(failure); }
	}
	// Lets the loop run a moment: a peer's close lands, a server's records are written.
	void settle() {
		const auto until = std::chrono::steady_clock::now() + 50ms;
		io.restart();
		while (std::chrono::steady_clock::now() < until) {
			io.run_for(5ms);
			io.restart();
		}
	}
	// One request on `lease`: connect if Fresh, then exchange.
	void exchange(Pool::Lease& lease, ResponseParser& parser, std::chrono::milliseconds timeout = 2s) {
		run([&]() -> task::task<void> {
			task::deadline<task::asio_scheduler> deadline(scheduler, std::chrono::steady_clock::now() + timeout);
			co_await lease.connect(deadline.token());
			co_await lease.exchange(wire(), parser, deadline.token());
		});
	}
	static std::string wire() {
		http::Request r;
		r.method = "POST";
		r.target = "/x";
		r.headers = {{"Host", "localhost"}};
		r.body = "{}";
		return r.serialize();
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
};
static bool same(const http::client::PoolStats& s, std::uint64_t connects, std::uint64_t handshakes, std::uint64_t reuse_attempts,
	std::uint64_t reuses, std::uint64_t retirements, std::uint64_t pressure, std::size_t live, std::size_t leased) {
	const bool ok = s.connects == connects && s.handshakes == handshakes && s.reuse_attempts == reuse_attempts && s.reuses == reuses &&
		s.retirements == retirements && s.pressure == pressure && s.live == live && s.leased == leased;
	if (!ok) {
		std::printf("  stats: connects %llu handshakes %llu reuse_attempts %llu reuses %llu retirements %llu pressure %llu live %zu leased %zu\n",
			(unsigned long long)s.connects, (unsigned long long)s.handshakes, (unsigned long long)s.reuse_attempts, (unsigned long long)s.reuses,
			(unsigned long long)s.retirements, (unsigned long long)s.pressure, s.live, s.leased);
	}
	return ok;
}

// F1: the client builds its stream after TCP connect; a name the certificate does not carry fails
// with Error{trust}, leaves the entry Fresh, and may be tried again.
static void connect() {
	Fixture f;
	{
		auto lease = f.pool->acquire(f.key(), f.io.get_executor());
		ResponseParser parser;
		f.exchange(lease, parser);
		check(lease.connected() && parser.complete() && parser.response().body == "ok", "connect: a lease connects, handshakes and exchanges");
		check(same(f.pool->stats(), 1, 1, 0, 0, 0, 0, 1, 1), "connect: connects 1, handshakes 1, live 1, leased 1");
	}
	{
		bool direct = false;
		f.run([&]() -> task::task<void> {
			auto stream = co_await http::client::connect(f.io.get_executor(), f.server.endpoint(), *f.contexts.client, "localhost", {});
			direct = SSL_get_verify_result(stream.native_handle()) == X509_V_OK;
		});
		check(direct, "connect: http::client::connect returns a verified stream");
	}
	auto lease = f.pool->acquire(f.key("wrong.example"), f.io.get_executor());
	ResponseParser parser;
	check(Fixture::failure_of([&] { f.exchange(lease, parser); }) == Failure::trust && !lease.connected(),
		"connect: a wrong name fails with Error{trust}, the entry Fresh");
	check(Fixture::failure_of([&] { f.exchange(lease, parser); }) == Failure::trust, "connect: connect may run again");
	check(same(f.pool->stats(), 3, 1, 0, 0, 0, 0, 2, 1), "connect: each attempt counts its TCP connect, no handshake");
}

// F2: what pending() sees at release and at acquire.
static void pending() {
	{
		Fixture f;
		f.server.script.push_back({ok_reply, "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nstray"});
		{
			auto lease = f.pool->acquire(f.key(), f.io.get_executor());
			ResponseParser parser;
			f.exchange(lease, parser);
			check(parser.complete() && parser.response().body == "ok", "pending: the response, a second record behind it");
		}
		check(same(f.pool->stats(), 1, 1, 0, 0, 1, 0, 0, 0), "pending: the record read ahead retires the connection at release");
		auto lease = f.pool->acquire(f.key(), f.io.get_executor());
		check(!lease.connected() && f.pool->stats().reuse_attempts == 0, "pending: the next acquire is Fresh");
	}
	for (const bool reset : {false, true}) {
		Fixture f;
		{
			auto lease = f.pool->acquire(f.key(), f.io.get_executor());
			ResponseParser parser;
			f.exchange(lease, parser);
		}
		check(same(f.pool->stats(), 1, 1, 0, 0, 0, 0, 1, 0), "pending: an answered connection goes Idle");
		f.server.last().close(reset);
		f.settle();
		auto lease = f.pool->acquire(f.key(), f.io.get_executor());
		check(!lease.connected() && same(f.pool->stats(), 1, 1, 0, 0, 1, 0, 1, 1),
			reset ? "pending: an Idle connection reset by its peer retires at acquire, which answers Fresh"
				  : "pending: an Idle connection its peer closed (FIN) retires at acquire, which answers Fresh");
		ResponseParser parser;
		f.exchange(lease, parser);
		check(parser.complete() && f.pool->stats().connects == 2, "pending: the Fresh lease connects anew");
	}
	{
		Fixture f;
		{
			auto lease = f.pool->acquire(f.key(), f.io.get_executor());
			ResponseParser parser;
			f.exchange(lease, parser);
		}
		const std::string late = "late";
		::SSL_write(f.server.last().stream.native_handle(), late.data(), static_cast<int>(late.size()));
		f.settle();
		auto lease = f.pool->acquire(f.key(), f.io.get_executor());
		check(!lease.connected() && f.pool->stats().retirements == 1, "pending: an Idle connection its peer wrote to retires at acquire");
	}
}

// F3: the exchange decides reuse.
static void reuse() {
	{
		Fixture f;
		f.server.script.push_back({ok_reply + "X"});
		{
			auto lease = f.pool->acquire(f.key(), f.io.get_executor());
			ResponseParser parser;
			check(Fixture::failure_of([&] { f.exchange(lease, parser); }) == Failure::framing, "reuse: a byte past a keep-alive response fails the exchange");
		}
		auto lease = f.pool->acquire(f.key(), f.io.get_executor());
		check(!lease.connected() && same(f.pool->stats(), 1, 1, 0, 0, 1, 0, 1, 1), "reuse: and the next acquire is Fresh");
	}
	{
		Fixture f;
		f.server.script.push_back({"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nhalf"});
		{
			auto lease = f.pool->acquire(f.key(), f.io.get_executor());
			ResponseParser parser;
			check(Fixture::failure_of([&] { f.exchange(lease, parser, 200ms); }).has_value() && !parser.complete(),
				"reuse: a body cut short by the deadline fails the exchange");
		}
		check(same(f.pool->stats(), 1, 1, 0, 0, 1, 0, 0, 0), "reuse: a failed exchange retires without the caller's word");
	}
	{
		Fixture f;
		f.server.script.push_back({"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\nok"});
		{
			auto lease = f.pool->acquire(f.key(), f.io.get_executor());
			ResponseParser parser;
			f.exchange(lease, parser);
			check(parser.complete() && !parser.keep_alive(), "reuse: a Connection: close response");
		}
		check(f.pool->stats().retirements == 1 && f.pool->stats().live == 0, "reuse: retires at release");
	}
	{
		Fixture f;
		{
			auto lease = f.pool->acquire(f.key(), f.io.get_executor());
			ResponseParser parser;
			f.exchange(lease, parser);
			lease.retire();
		}
		check(f.pool->stats().retirements == 1 && f.pool->stats().live == 0, "reuse: retire() after a good exchange retires");
	}
}

// F4: the lifecycle table, cell by cell.
static void lifecycle() {
	Fixture f(1);
	{
		auto lease = f.pool->acquire(f.key(), f.io.get_executor());
		check(same(f.pool->stats(), 0, 0, 0, 0, 0, 0, 1, 1) && f.pool->stats().peak_live == 1, "lifecycle: Empty, acquire: Fresh");
		ResponseParser parser;
		bool logic = false;
		try {
			f.run([&]() -> task::task<void> { co_await lease.exchange(Fixture::wire(), parser, {}); });
		} catch (const std::logic_error&) {
			logic = true;
		}
		check(logic, "lifecycle: Fresh, exchange: std::logic_error");
		check(Fixture::failure_of([&] { (void)f.pool->acquire(f.key(), f.io.get_executor()); }) == Failure::pressure &&
				  f.pool->stats().pressure == 1,
			"lifecycle: every entry leased, acquire: Error{pressure}");
	}
	check(same(f.pool->stats(), 0, 0, 0, 0, 1, 1, 0, 0), "lifecycle: Fresh, release: Empty, a retirement");
	{
		auto lease = f.pool->acquire(f.key(), f.io.get_executor());
		ResponseParser parser;
		f.exchange(lease, parser);
		check(same(f.pool->stats(), 1, 1, 0, 0, 1, 1, 1, 1), "lifecycle: Fresh, connect: Leased");
		f.run([&]() -> task::task<void> { co_await lease.connect({}); });
		check(f.pool->stats().connects == 1, "lifecycle: Leased, connect: a no-op");
	}
	check(same(f.pool->stats(), 1, 1, 0, 0, 1, 1, 1, 0), "lifecycle: Leased, release with a reuse verdict: Idle");
	{
		auto lease = f.pool->acquire(f.key(), f.io.get_executor());
		check(lease.connected() && same(f.pool->stats(), 1, 1, 1, 0, 1, 1, 1, 1), "lifecycle: Idle, acquire matching: Leased, a reuse attempt");
		ResponseParser parser;
		f.exchange(lease, parser);
	}
	check(same(f.pool->stats(), 1, 1, 1, 1, 1, 1, 1, 0), "lifecycle: a reused lease's release: Idle, a reuse");
	{
		auto other = f.key();
		other.binding[0] = 2;
		auto lease = f.pool->acquire(other, f.io.get_executor());
		check(!lease.connected() && same(f.pool->stats(), 1, 1, 1, 1, 2, 1, 1, 1), "lifecycle: Idle, acquire for another key: evicted, Fresh");
	}
	{
		auto lease = f.pool->acquire(f.key(), f.io.get_executor());
		ResponseParser parser;
		f.exchange(lease, parser);
	}
	check(f.pool->stats().live == 1 && f.pool->stats().leased == 0, "lifecycle: Idle again");
	f.pool->close();
	check(same(f.pool->stats(), 2, 2, 1, 1, 4, 1, 0, 0), "lifecycle: Idle, close(): Empty, socket closed");
	bool logic = false;
	try {
		(void)f.pool->acquire(f.key(), f.io.get_executor());
	} catch (const std::logic_error&) {
		logic = true;
	}
	check(logic, "lifecycle: closed, acquire: std::logic_error");

	Fixture g(1);
	{
		auto lease = g.pool->acquire(g.key(), g.io.get_executor());
		ResponseParser parser;
		g.exchange(lease, parser);
		g.pool->close();
		check(g.pool->stats().live == 1, "lifecycle: close() with a lease out keeps it");
	}
	check(same(g.pool->stats(), 1, 1, 0, 0, 1, 0, 0, 0), "lifecycle: its release after close(): Empty, no socket left");
	std::weak_ptr<Pool> held;
	{
		auto pool = Pool::make(g.io.get_executor(), 1);
		held = pool;
		auto lease = pool->acquire(g.key(), g.io.get_executor());
		pool.reset();
		check(!held.expired(), "lifecycle: a lease holds its pool alive");
	}
	check(held.expired(), "lifecycle: the pool is freed with its last lease");
}

// F5: one executor.
static void executor() {
	Fixture f;
	asio::io_context other;
	bool invalid = false;
	try {
		(void)f.pool->acquire(f.key(), other.get_executor());
	} catch (const std::invalid_argument&) {
		invalid = true;
	}
	check(invalid && same(f.pool->stats(), 0, 0, 0, 0, 0, 0, 0, 0), "executor: an acquire from another io_context throws and counts nothing");
}

int main(int argc, char** argv) {
	const std::pair<const char*, void (*)()> parts[] = {
		{"connect", connect}, {"pending", pending}, {"reuse", reuse}, {"lifecycle", lifecycle}, {"executor", executor}};
	for (const auto& [name, part] : parts) {
		if (argc < 2 || std::strcmp(argv[1], name) == 0) { part(); }
	}
	std::printf("%s\n", failures ? "FAILED" : "PASSED");
	return failures ? 1 : 0;
}
