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

// ResponseParser: the client's half of RequestParser. Received bytes in, one completed
// http::Response out, its body buffered or handed to a BodySink the headers callback chooses.
// It owns http-parser and knows nothing of sockets; http_client.h drives it over a stream.
// See docs/design/client.md.

#pragma once

#include <cctype>
#include <climits>
#include <cstddef>
#include <exception>
#include <functional>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <http_parser.h>

#include "http_message.h"

namespace http::client {

// Why a client exchange failed, beside socket errors (asio::system_error) and what a caller's
// callback throws.
enum class Failure {
	framing,    // not a response this client accepts, or bytes past it
	limit,      // past one of ResponseParser::Limits
	truncated,  // the connection ended before the response did
	trust,      // the server's certificate or name did not verify
	deadline,   // run()'s deadline passed
	pressure,   // every pool entry is leased
};

class Error : public std::runtime_error {
public:
	Error(Failure failure, const std::string& what) : std::runtime_error(what), failure_(failure) {}
	Failure failure() const noexcept { return failure_; }

private:
	Failure failure_;
};

}  // namespace http::client

namespace http {

class ResponseParser {
public:
	static constexpr std::size_t unbounded = std::numeric_limits<std::size_t>::max();
	struct Limits {
		std::size_t head_bytes = 65536;   // header field and value bytes of one head
		std::size_t fields = 128;         // header fields of one head
		std::size_t body_bytes = unbounded;   // a buffered body (a sink's is the sink's)
		std::size_t wire_bytes = unbounded;   // every byte fed
	};
	// What a header field costs beyond its bytes, as the head admission charges it: its pair of
	// strings and its slot, with growth slack.
	static constexpr std::size_t field_bytes = 96;
	// At headers-complete: throws to refuse the head, returns a sink for the body or null to buffer it.
	using HeadersCallback = std::function<std::unique_ptr<BodySink>(const Response&)>;
	// Each head fragment's bytes before they are stored, and field_bytes per field; throws to refuse.
	using HeadAdmission = std::function<void(std::size_t)>;

	// Delegates rather than defaulting `limits`: a nested class's member initializers are not usable
	// in the enclosing class's default arguments.
	ResponseParser() : ResponseParser(Limits{}) {}
	explicit ResponseParser(Limits limits, bool head_request = false) : limits_(limits), head_request_(head_request) {
		http_parser_settings_init(&settings_);
		settings_.on_header_field = &on_header_field;
		settings_.on_header_value = &on_header_value;
		settings_.on_headers_complete = &on_headers_complete;
		settings_.on_body = &on_body;
		settings_.on_message_complete = &on_message_complete;
		http_parser_init(&parser_, HTTP_RESPONSE);
		parser_.data = this;
		response_.content_type.clear();
	}
	ResponseParser(const ResponseParser&) = delete;
	ResponseParser& operator=(const ResponseParser&) = delete;

	void set_headers_callback(HeadersCallback callback) { headers_callback_ = std::move(callback); }
	void set_head_admission(HeadAdmission admission) { admission_ = std::move(admission); }

	// Parses up to the end of the response and returns the bytes consumed: fewer than `size`
	// once complete means bytes past it. Throws client::Error{framing, limit}, or what a callback
	// threw (rethrown after http-parser returns); a parser that threw takes no more input.
	std::size_t feed(const char* data, std::size_t size) {
		if (failed_) { throw client::Error(client::Failure::framing, "http response: fed after a failure"); }
		if (complete_) { return 0; }
		if (size > limits_.wire_bytes - wire_) { fail(); throw client::Error(client::Failure::limit, "http response wire bound"); }
		wire_ += size;
		const std::size_t consumed = http_parser_execute(&parser_, &settings_, data, size);
		check();
		return consumed;
	}
	// The connection ended: completes an EOF-delimited body, else throws client::Error{truncated}.
	void eof() {
		if (complete_) { return; }
		if (!failed_) {
			http_parser_execute(&parser_, &settings_, nullptr, 0);
			if (error_) { check(); }
		}
		if (!complete_) { fail(); throw client::Error(client::Failure::truncated, "http response truncated"); }
	}

	bool complete() const noexcept { return complete_; }
	// http-parser's verdict for the complete response: false for EOF framing and Connection: close.
	bool keep_alive() const noexcept { return complete_ && keep_alive_; }
	int http_minor() const noexcept { return parser_.http_minor; }
	// The response so far: its head once headers are complete.
	const Response& response() const noexcept { return response_; }
	Response take() { return std::move(response_); }

private:
	static constexpr int max_informational = 8;

	void fail() noexcept { failed_ = true; }
	void check() {
		if (error_) { fail(); std::rethrow_exception(std::exchange(error_, nullptr)); }
		const auto code = HTTP_PARSER_ERRNO(&parser_);
		if (code != HPE_OK && code != HPE_PAUSED) {
			fail();
			throw client::Error(client::Failure::framing, std::string("http response: ") + http_errno_description(code));
		}
	}
	// Runs work; an exception is kept for feed() and stops http-parser with an error.
	template <class Work>
	static int guarded(http_parser* p, Work&& work) noexcept {
		auto& self = *static_cast<ResponseParser*>(p->data);
		try {
			return work(self);
		} catch (...) {
			if (!self.error_) { self.error_ = std::current_exception(); }
			return -1;
		}
	}
	void admit(std::size_t bytes) {
		if (admission_) { admission_(bytes); }
	}
	void take_head_bytes(std::size_t n) {
		if (n > limits_.head_bytes - head_bytes_) { throw client::Error(client::Failure::limit, "http response head bound"); }
		admit(n);
		head_bytes_ += n;
	}
	void commit_field() {
		if (fields_ == limits_.fields) { throw client::Error(client::Failure::limit, "http response field bound"); }
		if (field_ == "transfer-encoding" && std::exchange(transfer_encoding_, true)) {
			throw client::Error(client::Failure::framing, "http response: a second Transfer-Encoding");
		}
		admit(field_bytes);
		++fields_;
		if (field_ == "content-type" && !content_type_) {
			response_.content_type = value_;
			content_type_ = true;
		}
		response_.headers.emplace_back(std::move(field_), std::move(value_));
		field_.clear();
		value_.clear();
		reading_value_ = false;
	}
	// A 1xx answer ended: forget its head and parse the next.
	void next_head() {
		if (++informational_ > max_informational) { throw client::Error(client::Failure::framing, "http response: too many 1xx answers"); }
		response_ = Response{};
		response_.content_type.clear();
		head_bytes_ = fields_ = 0;
		content_type_ = transfer_encoding_ = headers_done_ = false;
	}

	static int on_header_field(http_parser* p, const char* at, std::size_t n) {
		return guarded(p, [&](ResponseParser& self) {
			if (self.headers_done_) { throw client::Error(client::Failure::framing, "http response: trailers"); }
			if (self.reading_value_) { self.commit_field(); }
			self.take_head_bytes(n);
			for (std::size_t i = 0; i < n; ++i) { self.field_ += static_cast<char>(std::tolower(static_cast<unsigned char>(at[i]))); }
			return 0;
		});
	}
	static int on_header_value(http_parser* p, const char* at, std::size_t n) {
		return guarded(p, [&](ResponseParser& self) {
			self.take_head_bytes(n);
			self.reading_value_ = true;
			self.value_.append(at, n);
			return 0;
		});
	}
	static int on_headers_complete(http_parser* p) {
		return guarded(p, [&](ResponseParser& self) {
			if (!self.field_.empty() || self.reading_value_) { self.commit_field(); }
			if (p->http_major != 1) { throw client::Error(client::Failure::framing, "http response version"); }
			if (p->status_code == 101 || p->upgrade) { throw client::Error(client::Failure::framing, "http response: an upgrade"); }
			self.headers_done_ = true;
			if (p->status_code >= 100 && p->status_code < 200) { return 1; }   // bodyless, skipped at its end
			self.response_.status = p->status_code;
			self.response_.close = !http_should_keep_alive(p);
			if (self.headers_callback_) { self.sink_ = self.headers_callback_(self.response_); }
			if (!self.sink_ && p->content_length != ULLONG_MAX && p->content_length > self.limits_.body_bytes) {
				throw client::Error(client::Failure::limit, "http response body bound");
			}
			return self.head_request_ || p->status_code == 204 || p->status_code == 304 ? 1 : 0;   // 1: no body
		});
	}
	static int on_body(http_parser* p, const char* at, std::size_t n) {
		return guarded(p, [&](ResponseParser& self) {
			if (self.sink_) {
				self.sink_->write(std::string_view(at, n));
			} else {
				if (n > self.limits_.body_bytes - self.response_.body.size()) {
					throw client::Error(client::Failure::limit, "http response body bound");
				}
				self.response_.body.append(at, n);
			}
			return 0;
		});
	}
	static int on_message_complete(http_parser* p) {
		return guarded(p, [&](ResponseParser& self) {
			if (p->status_code >= 100 && p->status_code < 200) {
				self.next_head();
				return 0;
			}
			if (self.sink_) { self.sink_->end(); }
			self.keep_alive_ = http_should_keep_alive(p) != 0;
			self.response_.close = !self.keep_alive_;
			self.complete_ = true;
			http_parser_pause(p, 1);   // bytes past the response stay unconsumed
			return 0;
		});
	}

	http_parser parser_;
	http_parser_settings settings_;
	Limits limits_;
	bool head_request_;
	HeadersCallback headers_callback_;
	HeadAdmission admission_;
	Response response_;
	std::unique_ptr<BodySink> sink_;
	std::string field_, value_;
	std::exception_ptr error_;
	std::size_t head_bytes_ = 0, fields_ = 0, wire_ = 0;
	int informational_ = 0;
	bool reading_value_ = false, headers_done_ = false, content_type_ = false, transfer_encoding_ = false;
	bool complete_ = false, keep_alive_ = false, failed_ = false;
};

}  // namespace http
