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

// The HTTPS client (target http::client_tls): a verified TLS connection on reactor::tls::Stream,
// and Pool, a fixed-capacity, single-executor pool of them. See docs/design/client.md, whose
// lifecycle table is what Pool implements.

#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <asio/ssl.hpp>
#include <openssl/ssl.h>
#include <openssl/x509.h>

#include "reactor_tls.h"
#include "reactor_tls_stream.h"

#include "http_client.h"

namespace http::client {

// TLS over a connected socket: the stream is built on it (a stream needs an open socket), bound
// to `hostname` (SNI and the name verified), and handshaken. Error{trust} when the chain or the
// name does not verify, else the handshake's error as asio::system_error.
inline task::task<reactor::tls::Stream> handshake(asio::ip::tcp::socket socket, asio::ssl::context& context, const std::string& hostname,
	task::cancel_token token) {
	reactor::tls::Stream stream(std::move(socket), context);
	reactor::tls::bind_hostname(stream.native_handle(), hostname);
	const asio::error_code error = co_await task::await_asio<void(asio::error_code)>(
		[&](auto handler) { stream.async_handshake(asio::ssl::stream_base::client, std::move(handler)); }, token);
	if (::SSL_get_verify_result(stream.native_handle()) != X509_V_OK) { throw Error(Failure::trust, "http TLS verification failed"); }
	if (error) { throw asio::system_error(error, "http TLS handshake"); }
	co_return stream;
}

inline task::task<reactor::tls::Stream> connect(const asio::any_io_executor& executor, const asio::ip::tcp::endpoint& endpoint,
	asio::ssl::context& context, const std::string& hostname, task::cancel_token token) {
	co_return co_await handshake(co_await connect(executor, endpoint, token), context, hostname, token);
}

// What a pooled connection is for: a lease reuses only a connection of an equal key. The binding
// is the caller's credential partition (a hash of what authenticated the connection, say).
struct Key {
	asio::ip::tcp::endpoint endpoint;
	std::shared_ptr<asio::ssl::context> tls;
	std::array<unsigned char, 32> binding{};
	std::string hostname;
	bool same(const Key& other) const noexcept {
		return endpoint == other.endpoint && tls.get() == other.tls.get() && !tls.owner_before(other.tls) &&
			!other.tls.owner_before(tls) && binding == other.binding && hostname == other.hostname;
	}
};

struct PoolStats {
	std::uint64_t connects = 0, handshakes = 0, reuse_attempts = 0, reuses = 0, retirements = 0, pressure = 0;
	std::size_t live = 0, leased = 0, peak_live = 0;
};

// Every call runs on the pool's executor, which acquire() checks; the pool takes no lock. A lease
// holds the pool alive. Entries, streams included, come from `Allocator`. Before the executor's
// loop stops, the owner calls close() there (or drops its last reference to an unleased pool).
template <class Allocator = std::allocator<std::byte>>
class Pool : public std::enable_shared_from_this<Pool<Allocator>> {
	struct Private {};
	enum class State : unsigned char { empty, leased, idle };
	struct Entry {
		Key key;
		std::optional<reactor::tls::Stream> stream;   // none while Fresh
		State state = State::empty;
		bool reused = false;
	};
	using EntryAllocator = typename std::allocator_traits<Allocator>::template rebind_alloc<Entry>;

public:
	class Lease;

	static std::shared_ptr<Pool> make(asio::any_io_executor executor, std::size_t capacity, Allocator allocator = {}) {
		using Own = typename std::allocator_traits<Allocator>::template rebind_alloc<Pool>;
		return std::allocate_shared<Pool>(Own(allocator), Private{}, std::move(executor), capacity, allocator);
	}
	Pool(Private, asio::any_io_executor executor, std::size_t capacity, Allocator allocator)
		: executor_(std::move(executor)), entries_(EntryAllocator(allocator)) {
		if (!capacity || capacity > 65536) { throw std::invalid_argument("http::client::Pool capacity"); }
		entries_.resize(capacity);
	}
	Pool(const Pool&) = delete;
	Pool& operator=(const Pool&) = delete;
	~Pool() { close(); }

	// The first Idle match that has nothing pending, else a Fresh entry in the first Empty slot,
	// else in the first Idle slot (evicted). An Idle match with something pending (its peer
	// closed, reset or wrote) retires on the way. Throws std::invalid_argument for another
	// executor (nothing counted), Error{pressure} when every entry is leased, std::logic_error
	// once closed.
	Lease acquire(const Key& key, const asio::any_io_executor& caller) {
		if (caller != executor_) { throw std::invalid_argument("http::client::Pool executor mismatch"); }
		if (closed_) { throw std::logic_error("http::client::Pool closed"); }
		if (!key.tls) { throw std::invalid_argument("http::client::Pool key without TLS"); }
		std::optional<std::size_t> empty, idle;
		for (std::size_t i = 0; i < entries_.size(); ++i) {
			Entry& entry = entries_[i];
			if (entry.state == State::idle && entry.key.same(key)) {
				if (!entry.stream->pending()) {
					entry.state = State::leased;
					entry.reused = true;
					++stats_.leased;
					++stats_.reuse_attempts;
					return Lease(this->shared_from_this(), i);
				}
				retire(entry);
			}
			if (entry.state == State::empty && !empty) { empty = i; }
			if (entry.state == State::idle && !idle) { idle = i; }
		}
		if (!empty && !idle) {
			++stats_.pressure;
			throw Error(Failure::pressure, "http::client::Pool is fully leased");
		}
		Entry& entry = entries_[empty ? *empty : *idle];
		if (entry.state == State::idle) { retire(entry); }
		entry.key = key;
		entry.state = State::leased;
		entry.reused = false;
		++stats_.leased;
		++stats_.live;
		stats_.peak_live = std::max(stats_.peak_live, stats_.live);
		return Lease(this->shared_from_this(), empty ? *empty : *idle);
	}
	// Retires every Idle entry and every leased one at its release; acquire() refuses from now on.
	void close() noexcept {
		closed_ = true;
		for (Entry& entry : entries_) {
			if (entry.state == State::idle) { retire(entry); }
		}
	}
	PoolStats stats() const noexcept { return stats_; }
	const asio::any_io_executor& executor() const noexcept { return executor_; }

private:
	void retire(Entry& entry) noexcept {
		if (entry.stream) {
			asio::error_code ignored;
			entry.stream->lowest_layer().close(ignored);
			entry.stream.reset();
		}
		entry.key = Key{};
		entry.state = State::empty;
		--stats_.live;
		++stats_.retirements;
	}
	void release(std::size_t index, bool reuse) noexcept {
		Entry& entry = entries_[index];
		--stats_.leased;
		if (reuse && !closed_ && entry.stream && !entry.stream->pending()) {
			if (entry.reused) { ++stats_.reuses; }
			entry.state = State::idle;
		} else {
			retire(entry);
		}
	}

	asio::any_io_executor executor_;
	std::vector<Entry, EntryAllocator> entries_;
	PoolStats stats_;
	bool closed_ = false;
};

// One leased entry. It is reused after release only on the verdict of its last exchange (complete,
// keep-alive, nothing past the response) with nothing pending then; a failed connect or exchange
// and retire() narrow the verdict to retirement, and nothing widens it.
template <class Allocator>
class Pool<Allocator>::Lease {
public:
	Lease(Lease&& other) noexcept
		: pool_(std::move(other.pool_)), index_(other.index_), reuse_(other.reuse_), vetoed_(other.vetoed_) {}
	Lease& operator=(Lease&&) = delete;
	~Lease() {
		if (pool_) { pool_->release(index_, reuse_ && !vetoed_); }
	}

	bool connected() const noexcept { return entry().stream.has_value(); }
	// A Fresh entry: connect, handshake and verify (`connects` counts the TCP connection,
	// `handshakes` the verified one). A failure leaves it Fresh, the stream it made destroyed, and
	// connect may run again. A connected entry: nothing.
	task::task<void> connect(task::cancel_token token) {
		if (entry().stream) { co_return; }
		reuse_ = false;
		Key& key = entry().key;
		auto socket = co_await client::connect(pool_->executor_, key.endpoint, token);
		++pool_->stats_.connects;
		auto stream = co_await handshake(std::move(socket), *key.tls, key.hostname, token);
		++pool_->stats_.handshakes;
		entry().stream.emplace(std::move(stream));
	}
	// client::exchange on the connection; its outcome is the reuse verdict.
	task::task<void> exchange(std::string_view wire, ResponseParser& parser, task::cancel_token token) {
		if (!entry().stream) { throw std::logic_error("http::client::Pool: an exchange before connect"); }
		reuse_ = false;
		co_await client::exchange(*entry().stream, wire, parser, std::move(token));
		reuse_ = parser.complete() && parser.keep_alive();
	}
	// The caller's veto: this connection is never reused.
	void retire() noexcept { vetoed_ = true; }
	reactor::tls::Stream& stream() {
		if (!entry().stream) { throw std::logic_error("http::client::Pool: no connection yet"); }
		return *entry().stream;
	}

private:
	friend class Pool;
	Lease(std::shared_ptr<Pool> pool, std::size_t index) noexcept : pool_(std::move(pool)), index_(index) {}
	Entry& entry() const noexcept { return pool_->entries_[index_]; }

	std::shared_ptr<Pool> pool_;
	std::size_t index_;
	bool reuse_ = false, vetoed_ = false;
};

}  // namespace http::client
