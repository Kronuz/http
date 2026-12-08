/*
 * Copyright (c) 2026 Germán Méndez Bravo (Kronuz)
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */

// The HTTP/1.1 client driver (target http::client): one task::task exchange over any Asio stream,
// a plain connect, and run(), which runs that task on a private loop for a blocking caller.
// TLS connect and the pool are http_client_tls.h. See docs/design/client.md.

#pragma once

#include <array>
#include <chrono>
#include <exception>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

#include <asio/buffer.hpp>
#include <asio/error.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/system_error.hpp>
#include <asio/write.hpp>

#include "task_asio.hh"

#include "http_message.h"
#include "http_response_parser.h"

namespace http::client {

// A TCP connection to `endpoint` on `executor`; the connect's error is thrown as asio::system_error.
inline task::task<asio::ip::tcp::socket> connect(const asio::any_io_executor& executor, const asio::ip::tcp::endpoint& endpoint,
	task::cancel_token token) {
	asio::ip::tcp::socket socket(executor);
	const asio::error_code error = co_await task::await_asio<void(asio::error_code)>(
		[&](auto handler) { socket.async_connect(endpoint, std::move(handler)); }, token);
	if (error) { throw asio::system_error(error, "http connect"); }
	co_return socket;
}

// The first reads fill a small buffer that keeps the frame small (and in task's frame pool when it
// stands alone); a read that fills it moves the rest of the response to one kBulkRead heap buffer.
inline constexpr std::size_t kHeadRead = 1024, kBulkRead = 16384;

// Writes `wire`, then reads until `parser` completes. Bytes past the response fail it with
// Error{framing}; an EOF first goes to parser.eof(), any other read error first is Error{truncated}.
// Every operation completes before the frame resumes, cancelled or not: the stream, the buffer
// and the parser outlive it.
template <class Stream>
task::task<void> exchange(Stream& stream, std::string_view wire, ResponseParser& parser, task::cancel_token token) {
	{
		const auto [error, written] = co_await task::await_asio<void(asio::error_code, std::size_t)>(
			[&](auto handler) { asio::async_write(stream, asio::buffer(wire.data(), wire.size()), std::move(handler)); }, token);
		if (error) { throw asio::system_error(error, "http write"); }
	}
	std::array<char, kHeadRead> head;
	std::unique_ptr<char[]> bulk;
	asio::mutable_buffer input = asio::buffer(head);
	while (!parser.complete()) {
		const auto [error, n] = co_await task::await_asio<void(asio::error_code, std::size_t)>(
			[&](auto handler) { stream.async_read_some(input, std::move(handler)); }, token);
		if (n && parser.feed(static_cast<const char*>(input.data()), n) < n) { throw Error(Failure::framing, "http response: bytes after the response"); }
		if (parser.complete()) { break; }
		if (error == asio::error::eof) {
			parser.eof();
		} else if (error || !n) {
			throw Error(Failure::truncated, "http response truncated: " + (error ? error.message() : std::string("an empty read")));
		}
		if (n == input.size() && !bulk) {
			bulk.reset(new char[kBulkRead]);
			input = asio::buffer(bulk.get(), kBulkRead);
		}
	}
}

namespace detail {
inline void request_stop(void* source) { static_cast<task::cancel_source*>(source)->request(); }
}  // namespace detail

// For a blocking caller: runs work(scheduler, token) on a private loop on this thread until it
// ends, and returns its value. The token is a deadline at `expires` on that loop, also requested
// there when `stop` is, from any thread. Throws Error{deadline} when the work failed after the
// deadline passed, else rethrows its exception. Throws std::logic_error on a task scheduler's
// thread, where it would stall that loop (and deadlock until the deadline when the peer is served
// there).
template <class T, class Work>
T run(std::chrono::steady_clock::time_point expires, const task::cancel_token& stop, Work work) {
	if (task::current()) { throw std::logic_error("http::client::run on a task scheduler's thread"); }
	asio::io_context io(1);
	task::asio_scheduler scheduler(io.get_executor());
	task::cancel_source stopped;
	bool expired = false;
	auto body = [&]() -> task::task<T> {
		task::deadline<task::asio_scheduler> deadline(scheduler, expires, stopped.token());
		try {
			co_return co_await work(scheduler, deadline.token());
		} catch (...) {
			expired = deadline.expired();
			throw;
		}
	};
	std::exception_ptr failure;
	bool finished = false;
	std::conditional_t<std::is_void_v<T>, bool, std::optional<T>> value{};
	{
		task::cancel_callback on_stop(stop, [&] { scheduler.post_call(&detail::request_stop, &stopped); });
		if constexpr (std::is_void_v<T>) {
			task::spawn(task::scheduler_ref::of(scheduler), body(), [&](std::exception_ptr error) {
				failure = error;
				finished = true;
			});
		} else {
			task::spawn(task::scheduler_ref::of(scheduler), body(), [&](std::exception_ptr error, std::optional<T> result) {
				failure = error;
				value = std::move(result);
				finished = true;
			});
		}
		io.run();
	}
	if (!finished) { throw std::logic_error("http::client::run: the work did not finish"); }
	if (failure) {
		if (expired) { throw Error(Failure::deadline, "http deadline"); }
		std::rethrow_exception(failure);
	}
	if constexpr (!std::is_void_v<T>) { return std::move(*value); }
}

}  // namespace http::client
