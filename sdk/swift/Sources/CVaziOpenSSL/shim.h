// OpenSSL bindings for the Swift SDK's TLS transport on Linux
// (Apple platforms use Network + Security instead; this target is
// only linked on Linux — see Package.swift). Requires OpenSSL
// headers at build time (libssl-dev on Debian/Ubuntu).
#ifndef VAZI_OPENSSL_SHIM_H
#define VAZI_OPENSSL_SHIM_H

#include <arpa/inet.h>
#include <openssl/err.h>
#include <openssl/ssl.h>

// SSL_set_tlsext_host_name is a macro, so it needs a real function
// for Swift to call. SNI is not sent for IP literals.
static inline int vazi_ssl_set_sni(SSL *ssl, const char *name) {
    unsigned char buf[16];
    if (inet_pton(AF_INET, name, buf) == 1 ||
        inet_pton(AF_INET6, name, buf) == 1) {
        return 1;
    }
    return SSL_set_tlsext_host_name(ssl, name);
}

// SSL_CTX_set_min_proto_version is a macro in OpenSSL 3.
static inline int vazi_ssl_ctx_set_min_tls12(SSL_CTX *ctx) {
    return SSL_CTX_set_min_proto_version(ctx, TLS1_2_VERSION);
}

// Hostname verification target: DNS name or IP SAN, matching what
// the other SDKs verify (tlsServerName, default host).
static inline int vazi_ssl_set_host(SSL *ssl, const char *name) {
    unsigned char buf[16];
    if (inet_pton(AF_INET, name, buf) == 1 ||
        inet_pton(AF_INET6, name, buf) == 1) {
        return X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(ssl), name);
    }
    return SSL_set1_host(ssl, name);
}

#endif
