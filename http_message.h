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

// The HTTP message values that cross the application seam. They are deliberately
// plain data: an application sees a request and fills in a response, and nothing
// here knows how the bytes were parsed (http-parser today), how they arrived (the
// Asio transport today), or which loop the handler runs on. That is what keeps the
// parser / transport choices swappable behind the handler. A request's cancellation is
// a task::cancel_token, the one mechanism the libraries share.

#pragma once

#include <algorithm>
#include <cctype>
#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "task.hh"

namespace task { class asio_scheduler; }

namespace http {

using Headers = std::vector<std::pair<std::string, std::string>>;

class BodyStream;   // http_body_stream.h -- the streamed request body (Request::body_stream)

// The reason a request is cancelled when its client hangs up (a read fails: a reset) or its
// reply is not delivered (the write fails or times out); the connection ends either way. A
// half-close (EOF) is not a hang-up. The service stopping cancels
// with task::cancel_reason::shutdown.
inline constexpr task::cancel_reason disconnected = task::cancel_reason::user;

// A transport's watch for a client hang-up that starts when the handler first asks for the
// request's cancel token (Request::cancel_token), so a handler that never asks never pays for
// it. engage() runs on the connection's loop, at most once per request, and calls
// Request::cancel(disconnected) before it returns when the client has already gone.
class CancelWatch {
public:
	virtual void engage() noexcept = 0;
protected:
	~CancelWatch() = default;
};

namespace detail { struct RequestAccess; }

// The base for an application's typed per-request state. The library owns the
// Request; an application attaches its own working state (a decoded body, resolved
// routes, timings, ...) by subclassing this and returning it from
// HttpHandler::create_extension(). This is how an app EXTENDS the request instead of
// keeping a parallel request object -- the library stays application-agnostic and the
// app never duplicates the HTTP fields. Reused connections reset it between requests.
struct RequestExtension {
	virtual ~RequestExtension() = default;
};

inline bool iequal(std::string_view a, std::string_view b) {
	if (a.size() != b.size()) { return false; }
	for (size_t i = 0; i < a.size(); ++i) {
		if (std::tolower(static_cast<unsigned char>(a[i])) != std::tolower(static_cast<unsigned char>(b[i]))) {
			return false;
		}
	}
	return true;
}

// The reason phrase for a status code. A small, common subset; anything else
// gets a generic phrase (the code is what matters on the wire).
inline const char* reason_phrase(int status) {
	switch (status) {
		case 200: return "OK";
		case 201: return "Created";
		case 202: return "Accepted";
		case 204: return "No Content";
		case 206: return "Partial Content";
		case 304: return "Not Modified";
		case 400: return "Bad Request";
		case 404: return "Not Found";
		case 405: return "Method Not Allowed";
		case 409: return "Conflict";
		case 412: return "Precondition Failed";
		case 413: return "Payload Too Large";
		case 416: return "Range Not Satisfiable";
		case 500: return "Internal Server Error";
		case 503: return "Service Unavailable";
		default:  return "Status";
	}
}


// Incremental body intake. A server application returns one from HttpHandler::on_request_body()
// to receive a request body as it arrives instead of buffered in Request::body; a client returns
// one from ResponseParser's headers callback to receive a response body the same way. write()
// runs for each chunk as it is parsed, then end() once the body is complete. For large or
// unbounded bodies (an NDJSON bulk load, a RESTORE, a stream of frames), where holding the whole
// body is wrong; whatever framing the chunks carry is the application's.
class BodySink {
public:
	virtual ~BodySink() = default;
	virtual void write(std::string_view chunk) = 0;
	virtual void end() = 0;
};

struct Request {
	std::string method;        // "GET", "POST", "PUT", ...
	std::string target;        // raw request target, e.g. "/items/42?pretty=1"
	std::string path;          // "/items/42"
	std::string query;         // "pretty=1"
	Headers headers;
	// The trailer section of a chunked body, kept apart from the headers: a trailer field
	// cannot change what the header section said (RFC 9110 section 6.5.1), and header()
	// does not look here. Buffered bodies only; a streamed body's trailers are dropped.
	Headers trailers;
	std::string body;
	int http_major = 1;
	int http_minor = 1;
	bool keep_alive = true;
	std::string remote;        // the client's IP address as the transport saw it ("" if unknown)

	// Set by the framework when the handler opted into a streamed body
	// (wants_body_stream()); the handler reads raw chunks from it with co_await (see
	// BodyStream) while the connection feeds them flow-controlled. Null otherwise.
	std::shared_ptr<BodyStream> body_stream;

	// Cancellation, delivered on the connection's loop while the handler runs: the transport
	// calls cancel() when the client hangs up (http::disconnected; a reset, not a half-close) or the service stops
	// (task::cancel_reason::shutdown); the first call wins. A handler observes it through
	// cancel_token(): polled (requested()), woken (a task::cancel_callback on it), or passed to
	// what it awaits (a budget, a linked task::cancel_source, a deadline's parent). The first
	// cancel_token() call engages the transport's disconnect watch (CancelWatch), which reports
	// a hang-up that happened before it at once. On the connection's loop only.
	task::cancel_token cancel_token() const {
		task::cancel_token token = source().token();
		if (cancel_watch_ && !token.requested()) { std::exchange(cancel_watch_, nullptr)->engage(); }
		return token;
	}
	void cancel(task::cancel_reason reason) { source().request(reason); }
	// For a transport: the watch the handler's first interest in cancellation engages, or
	// null. The transport clears it before the watch goes away.
	void set_cancel_watch(CancelWatch* watch) noexcept { cancel_watch_ = watch; }

	// The connection's reactor scheduler, which the handler runs on. Its executor() serves what
	// the handler starts on its loop: timers, sockets, task::deadline. Throws std::logic_error
	// for a request no transport is serving.
	task::asio_scheduler& scheduler() const {
		if (!scheduler_) { throw std::logic_error("request has no scheduler"); }
		return *scheduler_;
	}
	// For a transport: the scheduler of the loop that serves this request.
	void set_scheduler(task::asio_scheduler* scheduler) noexcept { scheduler_ = scheduler; }

	// The bound the transport applies to the request's reads and the rest of its reply: its
	// request_timeout from the start of the request's read, or time_point::max() when unbounded.
	// Set before handle(); the body hooks (create_extension, on_request_body, wants_body_stream)
	// see max(). A handler bounds its own waits by it.
	std::chrono::steady_clock::time_point deadline() const noexcept { return deadline_; }
	// For a transport: the deadline of this request.
	void set_deadline(std::chrono::steady_clock::time_point at) noexcept { deadline_ = at; }

	// Typed per-request application state (see RequestExtension). Created once at
	// headers-complete by HttpHandler::create_extension(), before on_request_body()
	// and wants_body_stream() so both can use it; reset when the connection is reused.
	// ext<T>() is the app's typed view of it (undefined if the wrong T or none set).
	// It stays mutable even through a const Request: the HTTP fields are immutable
	// during handle(), but the app's extension is its per-request working scratch.
	std::unique_ptr<RequestExtension> extension;

	template <typename T>
	T& ext() const { return static_cast<T&>(*extension); }

	std::string_view header(std::string_view name) const {
		for (const auto& [k, v] : headers) {
			if (iequal(k, name)) { return v; }
		}
		return {};
	}

	// The request's Content-Type (the application decodes the body accordingly);
	// empty if absent.
	std::string_view content_type() const { return header("Content-Type"); }

	// The request's HTTP/1.1 bytes: the request line, the headers in order, Connection from
	// keep_alive, Content-Length when the body is non-empty or the method is POST, PUT or PATCH,
	// then the body. Throws std::invalid_argument on a method or target that is not one token, a
	// header name that is not a token, a control byte in a value, or a field it writes itself
	// (Connection, Content-Length, Transfer-Encoding, Upgrade).
	std::string serialize() const {
		auto token = [](std::string_view s) {
			return !s.empty() && std::none_of(s.begin(), s.end(), [](unsigned char c) {
				return c <= 32 || c >= 127 || std::string_view("\"(),/:;<=>?@[\\]{}").find(char(c)) != std::string_view::npos;
			});
		};
		auto visible = [](std::string_view s, bool spaces) {
			return std::none_of(s.begin(), s.end(), [spaces](unsigned char c) { return c == 127 || (c < 32 && !(spaces && c == '\t')) || (!spaces && c == ' '); });
		};
		if (!token(method) || target.empty() || !visible(target, false)) { throw std::invalid_argument("http request line"); }
		std::size_t size = method.size() + target.size() + body.size() + 64;
		for (const auto& [k, v] : headers) {
			if (!token(k) || !visible(v, true) || iequal(k, "Connection") || iequal(k, "Content-Length") ||
				iequal(k, "Transfer-Encoding") || iequal(k, "Upgrade")) {
				throw std::invalid_argument("http request header");
			}
			size += k.size() + v.size() + 4;
		}
		std::string out;
		out.reserve(size);
		out += method;
		out += ' ';
		out += target;
		out += " HTTP/1.1\r\n";
		for (const auto& [k, v] : headers) {
			out += k; out += ": "; out += v; out += "\r\n";
		}
		out += keep_alive ? "Connection: keep-alive\r\n" : "Connection: close\r\n";
		if (!body.empty() || method == "POST" || method == "PUT" || method == "PATCH") {
			out += "Content-Length: ";
			out += std::to_string(body.size());
			out += "\r\n";
		}
		out += "\r\n";
		out += body;
		return out;
	}

	void clear() {
		method.clear(); target.clear(); path.clear(); query.clear();
		headers.clear(); trailers.clear(); body.clear();
		http_major = 1; http_minor = 1; keep_alive = true;
		body_stream.reset();
		extension.reset();
		cancel_.reset();
		cancel_watch_ = nullptr;
		scheduler_ = nullptr;
		deadline_ = std::chrono::steady_clock::time_point::max();
	}

private:
	friend struct detail::RequestAccess;
	// Made on first use, so a request nobody cancels or asks about allocates no source.
	task::cancel_source& source() const {
		if (!cancel_) { cancel_.emplace(); }
		return *cancel_;
	}
	mutable std::optional<task::cancel_source> cancel_;
	mutable CancelWatch* cancel_watch_ = nullptr;   // engaged once, then cleared
	task::asio_scheduler* scheduler_ = nullptr;
	std::chrono::steady_clock::time_point deadline_ = std::chrono::steady_clock::time_point::max();
};


struct Response {
	int status = 200;
	std::string content_type = "text/plain; charset=utf-8";
	Headers headers;
	std::string body;
	// When set, the connection closes after this response regardless of the
	// request's keep-alive (e.g. on an error). Otherwise keep-alive is honored.
	bool close = false;

	void set(int status_, std::string body_, std::string content_type_ = "text/plain; charset=utf-8") {
		status = status_;
		body = std::move(body_);
		content_type = std::move(content_type_);
	}

	void add_header(std::string name, std::string value) {
		headers.emplace_back(std::move(name), std::move(value));
	}

	// Serialize to the raw HTTP/1.1 response bytes.
	std::string serialize(bool keep_alive) const {
		std::string out;
		out.reserve(128 + body.size());
		out += "HTTP/1.1 ";
		out += std::to_string(status);
		out += ' ';
		out += reason_phrase(status);
		out += "\r\n";
		out += "Content-Type: ";
		out += content_type;
		out += "\r\n";
		out += "Content-Length: ";
		out += std::to_string(body.size());
		out += "\r\n";
		bool will_close = close || !keep_alive;
		out += will_close ? "Connection: close\r\n" : "Connection: keep-alive\r\n";
		for (const auto& [k, v] : headers) {
			out += k; out += ": "; out += v; out += "\r\n";
		}
		out += "\r\n";
		out += body;
		return out;
	}
};

}  // namespace http
