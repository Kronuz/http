// The caller's CPU and wall time per HTTPS exchange, as a session open makes it, against a TLS server on
// another thread (so the server's CPU is not the caller's):
//    client_open_bench pooled|fresh COUNT
// pooled: one exchange on a warm leased connection; fresh: connect, handshake and one exchange per open.
// Prints one JSON line. It carries no allocation counters (client_alloc_test counts those).
#include "../test/client_tls_server.h"

#include <time.h>

#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>

using http::ResponseParser;
using Pool = http::client::Pool<>;

static double thread_cpu_ns() {
	timespec t;
	::clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t);
	return double(t.tv_sec) * 1e9 + double(t.tv_nsec);
}
static double wall_ns() {
	return double(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count());
}

static std::string wire() {
	http::Request r;
	r.method = "POST";
	r.target = "/open";
	r.headers = {{"Host", "localhost"}, {"Authorization", "Bearer token"}, {"Content-Type", "application/json"}};
	r.keep_alive = false;
	r.body = "{}";
	return r.serialize();
}

int main(int argc, char** argv) {
	if (argc != 3) { return 2; }
	const std::string workload = argv[1];
	const int count = std::atoi(argv[2]);
	const bool pooled = workload == "pooled";
	if (!pooled && workload != "fresh") { return 2; }

	Contexts contexts;
	asio::io_context server_io;
	auto guard = asio::make_work_guard(server_io);
	Server server(server_io, contexts);
	std::thread thread([&] { server_io.run(); });

	asio::io_context io;
	task::asio_scheduler scheduler{io.get_executor()};
	auto pool = Pool::make(io.get_executor(), 1);
	http::client::Key key{server.endpoint(), contexts.client, {}, "localhost"};
	key.binding[0] = 1;

	auto open = [&] {
		const std::string request = wire();
		ResponseParser parser(ResponseParser::Limits{.head_bytes = 65536, .fields = 128});
		std::exception_ptr failure;
		bool done = false;
		io.restart();
		auto work = [&]() -> task::task<void> {
			task::deadline<task::asio_scheduler> deadline(scheduler, std::chrono::steady_clock::now() + std::chrono::seconds(30));
			if (pooled) {
				auto lease = pool->acquire(key, io.get_executor());
				co_await lease.connect(deadline.token());
				co_await lease.exchange(request, parser, deadline.token());
			} else {
				auto stream = co_await http::client::connect(io.get_executor(), key.endpoint, *key.tls, key.hostname, deadline.token());
				co_await http::client::exchange(stream, request, parser, deadline.token());
			}
		};
		task::spawn(task::scheduler_ref::of(scheduler), work(), [&](std::exception_ptr e) {
			failure = e;
			done = true;
		});
		while (!done) { io.run_one(); }
		if (failure) { std::rethrow_exception(failure); }
		if (parser.take().body != "ok") { std::abort(); }
	};

	for (int i = 0; i < std::min(count, 200); ++i) { open(); }
	const double cpu0 = thread_cpu_ns(), wall0 = wall_ns();
	for (int i = 0; i < count; ++i) { open(); }
	const double cpu = thread_cpu_ns() - cpu0, wall = wall_ns() - wall0;
	std::printf("{\"workload\":\"%s\",\"count\":%d,\"cpu_ns_per_open\":%.0f,\"wall_ns_per_open\":%.0f}\n", workload.c_str(), count, cpu / count,
		wall / count);

	pool->close();
	asio::post(server_io, [&] { server.stop(); });
	guard.reset();
	thread.join();
	return 0;
}
