#pragma once

// Optional TLS adapter: what serves HttpAsioService's Tls. Plain HTTP users retain the same
// API and dependencies.
#include "http_asio.h"
#include "reactor_tls_stream.h"
#include <asio/ssl.hpp>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <stdexcept>

namespace http {

namespace detail {
// The kind of a failed server handshake, from OpenSSL's reason code.
inline TlsFailure classify(const asio::error_code& error) {
	if (error.category() != asio::error::get_ssl_category()) { return TlsFailure::other; }
	switch (ERR_GET_REASON(static_cast<unsigned long>(error.value()))) {
	case SSL_R_HTTP_REQUEST:
	case SSL_R_HTTPS_PROXY_REQUEST:
	case SSL_R_WRONG_VERSION_NUMBER:
	case SSL_R_PACKET_LENGTH_TOO_LONG:
		return TlsFailure::protocol;  // not TLS at all, such as plain HTTP
	case SSL_R_UNSUPPORTED_PROTOCOL:
	case SSL_R_VERSION_TOO_LOW:
	case SSL_R_TLSV1_ALERT_PROTOCOL_VERSION:
		return TlsFailure::version;
	case SSL_R_NO_SHARED_CIPHER:
	case SSL_R_SSLV3_ALERT_HANDSHAKE_FAILURE:
		return TlsFailure::cipher;
	case SSL_R_TLSV1_ALERT_UNKNOWN_CA:
	case SSL_R_SSLV3_ALERT_BAD_CERTIFICATE:
	case SSL_R_SSLV3_ALERT_CERTIFICATE_EXPIRED:
	case SSL_R_SSLV3_ALERT_CERTIFICATE_UNKNOWN:
	case SSL_R_TLSV1_ALERT_DECRYPT_ERROR:
		return TlsFailure::certificate;  // the client refused this server's certificate
	default:
		return TlsFailure::other;
	}
}
// A TLS connection: the handshake cap, then the handshake under a deadline linked to the
// session's token (shutdown ends it too), then the HTTP connection over the stream. The service's
// max_clients bounds TLS connections as it does plain ones, at the accept.
inline task::task<void> serve_tls_connection(asio::ip::tcp::socket socket, HttpHandler* handler, reactor::Reactor* reactor,
	ServiceState* state, reactor::SessionContext accepted) {
	const std::chrono::milliseconds deadline = state->limits.tls_handshake;
	auto fail = [&](TlsFailure why) {
		if (state->tls.failed) { state->tls.failed(why); }
	};
	// Queue time consumes the same deadline, before any SSL allocation.
	auto now = std::chrono::steady_clock::now();
	if (now >= accepted.accepted_at && now - accepted.accepted_at >= deadline) { fail(TlsFailure::deadline); co_return; }
	// The handshake cap precedes TLS allocation and is shared across reactor threads.
	if (state->handshakes.fetch_add(1) >= state->limits.tls_handshakes) {
		state->handshakes.fetch_sub(1);
		fail(TlsFailure::handshakes);
		co_return;
	}
	struct Handshake {
		std::atomic<std::size_t>* count;
		~Handshake() { release(); }
		void release() { if (count) { count->fetch_sub(1); count = nullptr; } }
	} handshake_slot{&state->handshakes};
	// Keep the context and stream alive through every original operation.
	reactor::tls::Stream stream(std::move(socket), *state->tls.context);
	// Subtract elapsed time instead of adding an unbounded duration to a clock.
	auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - accepted.accepted_at);
	if (elapsed >= deadline) { fail(TlsFailure::deadline); co_return; }
	asio::error_code handshake_error;
	{
		task::deadline<task::asio_scheduler> handshake(reactor->scheduler(),
			std::chrono::steady_clock::now() + (deadline - std::max(elapsed, std::chrono::milliseconds::zero())), accepted.stop);
		handshake_error = co_await task::await_asio<void(asio::error_code)>(
			[&](auto handler) { stream.async_handshake(asio::ssl::stream_base::server, std::move(handler)); }, handshake.token());
		if (handshake_error && handshake.expired()) { fail(TlsFailure::deadline); co_return; }
	}
	if (handshake_error) { fail(classify(handshake_error)); co_return; }
	handshake_slot.release();
	co_await serve_connection(std::move(stream), handler, reactor, state, std::move(accepted));
}
// `tls` as the service keeps it: checked against `limits` when it has a context.
inline Tls checked_tls(const Limits& limits, const Tls& tls) {
	if (tls.context && (limits.tls_handshake <= std::chrono::milliseconds::zero() || limits.tls_handshakes == 0)) {
		throw std::invalid_argument("http::Limits: TLS needs a handshake deadline and cap");
	}
	return tls;
}
} // namespace detail

inline HttpAsioService::HttpAsioService(HttpHandler& handler, std::size_t reactors, const Limits& limits, Tls tls)
	: HttpAsioService(handler, reactors, limits, detail::checked_tls(limits, tls),
		tls.context ? &detail::serve_tls_connection : &detail::serve_connection<asio::ip::tcp::socket>) {}

} // namespace http
