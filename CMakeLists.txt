# http: a generic, extensible HTTP/1.1 application framework on standalone Asio.
#
#   cmake -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build
#   ./build/kv_store 8080      # a REST app served through the HttpHandler seam
#
# An application implements one interface -- HttpHandler (Request in, response
# written out) -- and the framework does the rest: an Asio C++20-coroutine
# connection parses with http-parser, routes on a radix tree, negotiates content
# and encodings, streams or buffers the body, runs the handler (a coroutine on the
# connection's loop, suspended while it waits), and frames the response. The search
# engine becomes one HttpHandler; the demo is another.

cmake_minimum_required(VERSION 3.16)
project(http LANGUAGES C CXX)

include(FetchContent)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
	set(CMAKE_BUILD_TYPE Release)
endif()

find_package(Threads REQUIRED)

# The server (http::http) and the client (http::client, and http::client_tls with OpenSSL 3) build
# alone or together; a client-only build fetches neither the router nor the compressors.
option(HTTP_BUILD_SERVER "Build the server target http::http" ON)
option(HTTP_BUILD_CLIENT "Build the client targets http::client and, with OpenSSL 3, http::client_tls" ON)

if(HTTP_BUILD_SERVER)
	# --- the radix-tree path router (transport-agnostic) ---
	FetchContent_Declare(radix_router GIT_REPOSITORY https://github.com/Kronuz/radix-router.git GIT_TAG 67454c762ddd1bdddc2921d95ac3bc1f9ab7e384)
	FetchContent_MakeAvailable(radix_router)
endif()

# --- http-parser (the HTTP parser) ---
# The Joyent http_parser fork: its fixed method table holds Xapiand's REST verbs
# (COUNT, INFO, DUMP, RESTORE, ...), which stock llhttp rejects. The seam stays
# parser-agnostic, so this is contained inside the connection.
FetchContent_Declare(http_parser GIT_REPOSITORY https://github.com/Kronuz/http-parser.git GIT_TAG 38950a00039b2779cbe0e330041df222f1e13e47)
FetchContent_MakeAvailable(http_parser)

if(HTTP_BUILD_SERVER)
	# --- compressors (the deflate/gzip + zstd codecs) ---
	# Response compression (http_compression.h) negotiates Accept-Encoding and applies a
	# coding. The codecs are Kronuz/compressors (has compiled units + lz4/zstd/zlib
	# wiring). Previously reached transitively via Kronuz/server; now a direct dependency.
	FetchContent_Declare(compressors GIT_REPOSITORY https://github.com/Kronuz/compressors.git GIT_TAG 54dd2f0b2f99f800a9f91db4900d30581a4d9069)
	FetchContent_MakeAvailable(compressors)
endif()

# --- standalone Asio (the runtime + transport substrate) ---
# The reactor + TCP + C++20-coroutine transport (http_asio.h) rides on standalone
# Asio. Fetched rather than taken from a system/brew prefix (dependency policy);
# header-only, so ASIO_STANDALONE + the include path is all it needs -- the
# coroutine support comes from -std=c++20. Set ASIO_INCLUDE_DIR to reuse an
# existing checkout instead of fetching.
set(ASIO_INCLUDE_DIR "" CACHE PATH "use an existing standalone Asio include dir instead of fetching")
if(ASIO_INCLUDE_DIR STREQUAL "")
	FetchContent_Declare(asio GIT_REPOSITORY https://github.com/chriskohlhoff/asio.git GIT_TAG asio-1-36-0)
	FetchContent_MakeAvailable(asio)
	set(ASIO_INCLUDE_DIR "${asio_SOURCE_DIR}/asio/include")
endif()

# --- task: the coroutine type of handlers, connections, sessions and client exchanges, and their cancellation ---
# Header-only; its asio binding finds the ASIO_INCLUDE_DIR set above and fetches no second Asio. Declared before
# reactor, so this pin is the one reactor builds against too. Set FETCHCONTENT_SOURCE_DIR_TASK for a local checkout.
FetchContent_Declare(task GIT_REPOSITORY https://github.com/Kronuz/task.git GIT_TAG 477a7d3f15a8951f2047616b834753177d838a8b)
FetchContent_MakeAvailable(task)

# --- reactor: the generic Asio server runtime (shared reactor pool + accept + shutdown) and its TLS ---
# The reactor pool, the two accept/bind strategies, the admission gate, the abortable
# list, and the abort->grace->force->stop->join shutdown were extracted from http_asio.h into
# Kronuz/reactor so other Kronuz network services share one runtime; reactor::tls holds the TLS
# stream the server and the HTTPS client share. Header-only; rides on the same standalone Asio (so
# no second Asio fetch). A client-only build fetches it only for TLS (OpenSSL 3 found). Set
# FETCHCONTENT_SOURCE_DIR_REACTOR to use a local checkout (dev iteration). The pin is reactor:9e966bd, the first with
# reactor::tls::Stream; the stop phases (stop_accepting, wait_requests, cancel_requests, force_connections) need reactor:6fdd45f or later.
find_package(OpenSSL 3.0 QUIET)
if(HTTP_BUILD_SERVER OR (HTTP_BUILD_CLIENT AND OpenSSL_FOUND))
	FetchContent_Declare(reactor GIT_REPOSITORY https://github.com/Kronuz/reactor.git GIT_TAG 9e966bd6c7924a777158b46dec344897c60bbbb0)
	FetchContent_MakeAvailable(reactor)
endif()

# --- the http framework (header-only) ---
if(HTTP_BUILD_SERVER)
	add_library(http INTERFACE)
	target_include_directories(http INTERFACE "${CMAKE_CURRENT_SOURCE_DIR}" "${ASIO_INCLUDE_DIR}")
	target_compile_features(http INTERFACE cxx_std_20)
	target_compile_definitions(http INTERFACE ASIO_STANDALONE)
	target_link_libraries(http INTERFACE http_parser::http_parser radix_router::radix_router compressors::compressors reactor::reactor task::asio Threads::Threads)
	add_library(http::http ALIAS http)
endif()

# --- the HTTP/1.1 client (header-only): messages, ResponseParser, the driver; TLS and the pool on reactor::tls ---
if(HTTP_BUILD_CLIENT)
	add_library(http_client INTERFACE)
	target_include_directories(http_client INTERFACE "${CMAKE_CURRENT_SOURCE_DIR}" "${ASIO_INCLUDE_DIR}")
	target_compile_features(http_client INTERFACE cxx_std_20)
	target_compile_definitions(http_client INTERFACE ASIO_STANDALONE)
	target_link_libraries(http_client INTERFACE http_parser::http_parser task::asio Threads::Threads)
	add_library(http::client ALIAS http_client)
	if(TARGET reactor::tls)
		add_library(http_client_tls INTERFACE)
		target_link_libraries(http_client_tls INTERFACE http_client reactor::tls)
		add_library(http::client_tls ALIAS http_client_tls)
	endif()
endif()

# --- demo + benchmarks + tests (built only when this repo is top-level) ---
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
	if(HTTP_BUILD_SERVER)
		add_executable(kv_store examples/kv_store.cc)
		target_link_libraries(kv_store PRIVATE http)

		# Raw-Asio throughput ceiling (no framework): the reference the framework is
		# measured against. SO_REUSEPORT multi-reactor; run on Linux for real numbers.
		add_executable(bench_asio bench/bench_asio.cc)
		target_link_libraries(bench_asio PRIVATE http)

		# Framework throughput: the same fixed response served through HttpAsioService +
		# a trivial HttpHandler -- how close the framework gets to the raw ceiling.
		add_executable(bench_http examples/bench_http.cc)
		target_link_libraries(bench_http PRIVATE http)

		# The server comparison behind docs/perf/timeouts-cpu.md: a minimal Asio server, reactor::TcpServer and http
		# answering the same bytes, driven by wrk (bench/compare.sh). The Asio server is the library's own transport
		# dependency, so nothing extra is fetched for it. The comparators are separate executables, each OFF by default
		# and never a dependency of the http target: Boost.Beast (Boost from the system, find_package) and cpp-httplib
		# (a pinned release, a single header fetched here).
		option(HTTP_BUILD_BENCH "Build the http_server_compare benchmark server" OFF)
		option(HTTP_BENCH_BEAST "With HTTP_BUILD_BENCH, build http_server_beast (needs Boost 1.92)" OFF)
		option(HTTP_BENCH_HTTPLIB "With HTTP_BUILD_BENCH, build http_server_httplib (fetches cpp-httplib)" OFF)
		if(HTTP_BUILD_BENCH)
			add_executable(http_server_compare bench/server_compare.cc)
			target_link_libraries(http_server_compare PRIVATE http)
			# The counting build (operator new calls and Asio handler invocations per request, bench/counting.h): in the
			# benchmark binary only, never the library, and never the timed binary.
			option(HTTP_BENCH_COUNT_ALLOCS "Count allocations and Asio handlers in http_server_compare (not for timing)" OFF)
			if(HTTP_BENCH_COUNT_ALLOCS)
				# Task frames come from task's frame pool, as asio::awaitable frames come from Asio's frame recycling,
				# which ASIO_DISABLE_SMALL_BLOCK_RECYCLING leaves on: the same frame treatment as the S1 baseline.
				target_compile_definitions(http_server_compare PRIVATE HTTP_BENCH_COUNT_ALLOCS=1)
				target_include_directories(http_server_compare PRIVATE bench)
				add_executable(bench_counting_test test/bench_counting_test.cc)
				# The counter's own test: every spawned task frame reaches operator new.
				target_compile_definitions(bench_counting_test PRIVATE HTTP_BENCH_COUNT_ALLOCS=1 TASK_FRAME_POOL=0)
				target_include_directories(bench_counting_test PRIVATE bench)
				target_link_libraries(bench_counting_test PRIVATE http)
				add_test(NAME bench_counting COMMAND bench_counting_test)
				set_tests_properties(bench_counting PROPERTIES TIMEOUT 30)
			endif()
			if(HTTP_BENCH_BEAST)
				find_package(Boost 1.92.0 REQUIRED)
				add_executable(http_server_beast bench/server_beast.cc)
				target_link_libraries(http_server_beast PRIVATE Boost::headers Threads::Threads)
				target_compile_features(http_server_beast PRIVATE cxx_std_20)
			endif()
			if(HTTP_BENCH_HTTPLIB)
				# SOURCE_SUBDIR points at a directory without a CMakeLists.txt: only the header is wanted.
				FetchContent_Declare(httplib GIT_REPOSITORY https://github.com/yhirose/cpp-httplib.git GIT_TAG v0.64.0 SOURCE_SUBDIR none)
				FetchContent_MakeAvailable(httplib)
				add_executable(http_server_httplib bench/server_httplib.cc)
				target_include_directories(http_server_httplib PRIVATE "${httplib_SOURCE_DIR}")
				target_link_libraries(http_server_httplib PRIVATE Threads::Threads)
				target_compile_features(http_server_httplib PRIVATE cxx_std_20)
			endif()
		endif()

		enable_testing()
		add_executable(http_owned_stream_test test/owned_stream_test.cc)
		target_include_directories(http_owned_stream_test PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}")
		target_link_libraries(http_owned_stream_test PRIVATE task::task Threads::Threads)
		add_test(NAME owned_stream COMMAND http_owned_stream_test)
		set_tests_properties(owned_stream PROPERTIES TIMEOUT 30)
		add_executable(http_owned_stream_asio_test test/owned_stream_asio_test.cc)
		target_link_libraries(http_owned_stream_asio_test PRIVATE http)
		add_test(NAME owned_stream_asio COMMAND http_owned_stream_asio_test)
		set_tests_properties(owned_stream_asio PROPERTIES TIMEOUT 30)
		add_executable(coroutine_test test/coroutine_test.cc test/coroutine/body_stream.cc)
		target_link_libraries(coroutine_test PRIVATE http)
		target_compile_definitions(coroutine_test PRIVATE TASK_COUNT_FRAMES=1)   # task::detail::live_frames() counts
		add_test(NAME coroutine COMMAND coroutine_test)
		set_tests_properties(coroutine PROPERTIES TIMEOUT 120)
		# io_context handlers per request, counted by Asio's handler tracking (bench/counting_tracking.h).
		add_executable(handler_count_test test/handler_count_test.cc)
		target_include_directories(handler_count_test PRIVATE bench)
		target_link_libraries(handler_count_test PRIVATE http)
		add_test(NAME handler_count COMMAND handler_count_test)
		set_tests_properties(handler_count PROPERTIES TIMEOUT 60)
		# The request parser's checked-in corpus replays as a test; with HTTP_FUZZ (Clang) the
		# libFuzzer binary builds too.
		add_executable(request_parser_fuzz_replay fuzz/request_parser_fuzz.cc fuzz/replay.cc)
		target_link_libraries(request_parser_fuzz_replay PRIVATE http)
		add_test(NAME request_parser_fuzz_replay COMMAND request_parser_fuzz_replay "${CMAKE_CURRENT_SOURCE_DIR}/fuzz/corpus/request_parser")
		option(HTTP_FUZZ "Build the libFuzzer targets (Clang)" OFF)
		if(HTTP_FUZZ)
			add_executable(request_parser_fuzz fuzz/request_parser_fuzz.cc)
			target_link_libraries(request_parser_fuzz PRIVATE http)
			target_compile_options(request_parser_fuzz PRIVATE -fsanitize=fuzzer,address,undefined -fno-sanitize-recover=all)
			target_link_options(request_parser_fuzz PRIVATE -fsanitize=fuzzer,address,undefined)
		endif()
		add_executable(http_deferred_test test/deferred_test.cc)
		target_include_directories(http_deferred_test PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}")
		target_link_libraries(http_deferred_test PRIVATE task::task Threads::Threads)
		add_test(NAME deferred COMMAND http_deferred_test)
		set_tests_properties(deferred PROPERTIES TIMEOUT 60)

		# Transport-agnostic unit tests: method dispatch, 404 vs 405, param capture.
		add_executable(http_test test/test.cc)
		target_link_libraries(http_test PRIVATE http)
		add_test(NAME http COMMAND http_test)

		# The service's reactor lag probe.
		add_executable(lag_asio_test test/lag_asio_test.cc)
		target_link_libraries(lag_asio_test PRIVATE http)
		add_test(NAME lag_asio COMMAND lag_asio_test)
		set_tests_properties(lag_asio PROPERTIES TIMEOUT 30)

		# The Asio transport (http_asio.h) end-to-end over real TCP: the un-stallable
		# model, 503 backpressure, N reactors (both bind modes), keep-alive, compression,
		# streaming request-body intake, and error mapping.
		add_executable(asio_test test/asio_test.cc)
		target_link_libraries(asio_test PRIVATE http)
		add_test(NAME asio COMMAND asio_test)
		set_tests_properties(asio PROPERTIES TIMEOUT 60)

		# The TLS connection factory and its failure hook, when reactor built its TLS layer.
		if(TARGET reactor::tls)
			add_executable(tls_asio_test test/tls_asio_test.cc)
			target_link_libraries(tls_asio_test PRIVATE http reactor::tls)
			# The linked OpenSSL's headers as -I: clang searches /usr/local/include, where another OpenSSL's
			# headers may be, before -isystem directories, and drops an -I that repeats one.
			set_target_properties(tls_asio_test PROPERTIES NO_SYSTEM_FROM_IMPORTED ON)
			add_test(NAME tls_asio COMMAND tls_asio_test)
			set_tests_properties(tls_asio PROPERTIES TIMEOUT 60)

			# http::Limits at each bound, close_idle() and the phased stop, plain and over TLS.
			add_executable(limits_test test/limits_test.cc)
			target_link_libraries(limits_test PRIVATE http reactor::tls)
			set_target_properties(limits_test PROPERTIES NO_SYSTEM_FROM_IMPORTED ON)
			add_test(NAME limits COMMAND limits_test)
			set_tests_properties(limits PROPERTIES TIMEOUT 120)

			# A held read on a TLS connection's watch ends at its token, also between the lowest-layer
			# read's wake and the TLS stream's continuation.
			add_executable(tls_watch_test test/tls_watch_test.cc)
			target_link_libraries(tls_watch_test PRIVATE http reactor::tls)
			set_target_properties(tls_watch_test PROPERTIES NO_SYSTEM_FROM_IMPORTED ON)
			add_test(NAME tls_watch COMMAND tls_watch_test)
			set_tests_properties(tls_watch PROPERTIES TIMEOUT 60)
		endif()

		# The idle, header, and inactivity timeouts over real TCP.
		add_executable(timeouts_test test/timeouts_test.cc)
		target_link_libraries(timeouts_test PRIVATE http)
		add_test(NAME timeouts COMMAND timeouts_test)
		set_tests_properties(timeouts PROPERTIES TIMEOUT 60)

		# The connection's read-ahead watch and the sliced reply write over real TCP: the watch
		# bound, pipelining inside the window, disconnects, cut-short bodies, request smuggling.
		add_executable(readahead_test test/readahead_test.cc test/readahead/input_tests.cc)
		target_link_libraries(readahead_test PRIVATE http)
		add_test(NAME readahead COMMAND readahead_test)
		set_tests_properties(readahead PROPERTIES TIMEOUT 120)
	endif()
	# The client: messages, ResponseParser, the driver and run() over plain TCP; with TLS, the
	# handshake, reactor::tls::Stream's pending() as the pool sees it, and the pool's lifecycle.
	if(HTTP_BUILD_CLIENT)
		enable_testing()
		add_executable(client_test test/client_test.cc)
		target_link_libraries(client_test PRIVATE http::client)
		add_test(NAME client COMMAND client_test)
		set_tests_properties(client PROPERTIES TIMEOUT 60)
		if(TARGET http::client_tls)
			add_executable(client_tls_test test/client_tls_test.cc)
			target_link_libraries(client_tls_test PRIVATE http::client_tls)
			set_target_properties(client_tls_test PROPERTIES NO_SYSTEM_FROM_IMPORTED ON)
			add_test(NAME client_tls COMMAND client_tls_test)
			set_tests_properties(client_tls PROPERTIES TIMEOUT 60)
			# What one HTTPS exchange allocates, by value (counts operator new on the client's thread).
			# It replaces global operator new, which TSan's runtime owns; backtrace() is libexecinfo on FreeBSD.
			string(TOUPPER "${CMAKE_BUILD_TYPE}" _http_build_type)
			if(NOT "${CMAKE_CXX_FLAGS} ${CMAKE_CXX_FLAGS_${_http_build_type}} ${CMAKE_EXE_LINKER_FLAGS}" MATCHES "sanitize=thread")
				add_executable(client_alloc_test test/client_alloc_test.cc)
				target_link_libraries(client_alloc_test PRIVATE http::client_tls)
				if(CMAKE_SYSTEM_NAME STREQUAL "FreeBSD")
					target_link_libraries(client_alloc_test PRIVATE execinfo)
				endif()
				set_target_properties(client_alloc_test PROPERTIES NO_SYSTEM_FROM_IMPORTED ON)
				add_test(NAME client_alloc COMMAND client_alloc_test)
				set_tests_properties(client_alloc PROPERTIES TIMEOUT 60)
			endif()
			# The caller's CPU per exchange (bench/ab_client_open.sh); not a test.
			add_executable(client_open_bench bench/client_open_bench.cc)
			target_link_libraries(client_open_bench PRIVATE http::client_tls)
			set_target_properties(client_open_bench PROPERTIES NO_SYSTEM_FROM_IMPORTED ON)
		endif()
	endif()
endif()
