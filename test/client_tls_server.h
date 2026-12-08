// The scripted TLS server the client tests share: a context pair with a fresh self-signed
// certificate for localhost, and a server that answers each request with scripted records.
#pragma once

#include "http_client_tls.h"

#include <openssl/evp.h>
#include <openssl/x509v3.h>

#include <deque>
#include <memory>
#include <string>
#include <vector>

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

inline const std::string ok_reply = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok";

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

