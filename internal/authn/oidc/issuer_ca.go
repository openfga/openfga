package oidc

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"sync"

	"go.uber.org/zap"

	"github.com/openfga/openfga/pkg/logger"
)

// ErrIssuerCAFile is returned when the issuer CA file cannot be read or does not hold a valid PEM certificate bundle.
var ErrIssuerCAFile = errors.New("oidc: invalid issuer CA file")

// caFileTransport is an http.RoundTripper that trusts only the certificates in a PEM file
// for the OIDC discovery and JWKS requests. Only those requests pass through it: Authenticate
// validates tokens against the cached JWKS and never reads the file. They are rare: one
// discovery fetch at startup, then a JWKS refresh every jwkRefreshInterval, or for an unknown
// kid at most once per jwkRefreshRateLimit. The file is re-read before each of them and the
// TLS transport is rebuilt only when its contents change, so a rotated CA is honoured on the
// next fetch without a file watcher. The file is read under the lock, so overlapping fetches
// install bundles in the order they were read and a slow read of a retired bundle cannot replace
// a newer one. An https:// proxy is not the issuer: its own TLS handshake keeps the base
// transport's trust (the system roots by default), see proxyAwareTLS.
type caFileTransport struct {
	path     string
	base     *http.Transport
	logger   logger.Logger
	readFile func(string) ([]byte, error)

	mu        sync.Mutex
	pem       []byte
	transport *http.Transport
}

// newCAFileTransport loads path and returns a transport that clones base, replacing only its
// root CAs. A missing file or an invalid bundle is an error.
func newCAFileTransport(path string, base *http.Transport, log logger.Logger) (*caFileTransport, error) {
	t := &caFileTransport{path: path, base: base, logger: log, readFile: os.ReadFile}
	if _, err := t.current(); err != nil {
		return nil, err
	}
	return t, nil
}

// Every PEM block opens with pemBegin.
var pemBegin = []byte("-----BEGIN ")

// parseCABundle returns a pool holding every certificate in pemBytes. It is strict: every PEM
// block must be a CERTIFICATE that parses, nothing but whitespace may surround them, and at least
// one is required, so a truncated or mixed file is rejected instead of being partly trusted.
// On its own, pem.Decode is not enough: it skips any text before a block and any malformed block, so
// each block is checked to start the remaining input and to be the only block it consumed.
func parseCABundle(pemBytes []byte) (*x509.CertPool, int, error) {
	pool := x509.NewCertPool()
	count := 0
	rest := bytes.TrimSpace(pemBytes)
	for len(rest) > 0 {
		if !bytes.HasPrefix(rest, pemBegin) {
			return nil, 0, fmt.Errorf("%w: data that is not a PEM block", ErrIssuerCAFile)
		}
		block, next := pem.Decode(rest)
		if block == nil || bytes.Count(rest[:len(rest)-len(next)], pemBegin) != 1 {
			return nil, 0, fmt.Errorf("%w: malformed PEM block", ErrIssuerCAFile)
		}
		rest = bytes.TrimSpace(next)
		if block.Type != "CERTIFICATE" {
			return nil, 0, fmt.Errorf("%w: unexpected PEM block %q", ErrIssuerCAFile, block.Type)
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, 0, fmt.Errorf("%w: %w", ErrIssuerCAFile, err)
		}
		pool.AddCert(cert)
		count++
	}
	if count == 0 {
		return nil, 0, fmt.Errorf("%w: no PEM certificate", ErrIssuerCAFile)
	}
	return pool, count, nil
}

// current returns the transport for the file's current contents. Once a bundle has loaded,
// an unreadable or invalid file is logged and the last good bundle is kept, so a file cut off
// inside a certificate never drops trust in the issuer. A file cut off between two certificates
// parses as a valid, shorter bundle and is installed, so a rotated bundle must be replaced
// atomically (written to a new file and renamed over the old one), as Kubernetes Secret and
// ConfigMap volumes already do.
func (t *caFileTransport) current() (*http.Transport, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	pemBytes, err := t.readFile(t.path)

	if err == nil && t.transport != nil && bytes.Equal(pemBytes, t.pem) {
		return t.transport, nil
	}

	var pool *x509.CertPool
	var count int
	if err != nil {
		err = fmt.Errorf("%w: %w", ErrIssuerCAFile, err)
	} else {
		pool, count, err = parseCABundle(pemBytes)
	}
	if err != nil {
		if t.transport == nil {
			return nil, err
		}
		t.logger.Warn("OIDC issuer CA file could not be loaded, keeping the previous CA bundle",
			zap.String("path", t.path), zap.Error(err))
		return t.transport, nil
	}

	transport := t.base.Clone()
	transport.TLSClientConfig = &tls.Config{
		RootCAs:    pool,
		MinVersion: tls.VersionTLS12,
	}
	proxyAwareTLS(transport, t.base)
	if t.transport != nil {
		// Idle connections were verified against the previous bundle.
		t.transport.CloseIdleConnections()
	}
	t.transport = transport
	t.pem = pemBytes
	t.logger.Info("OIDC issuer CA bundle loaded", zap.String("path", t.path), zap.Int("certificates", count))
	return transport, nil
}

func (t *caFileTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	transport, err := t.current()
	if err != nil {
		return nil, err
	}
	return transport.RoundTrip(req)
}

// proxyAwareTLS makes transport verify an https:// proxy with base's trust rather than the
// issuer bundle. Go's net/http verifies both the proxy's handshake and the issuer's (tunnelled
// through CONNECT, or direct) against transport.TLSClientConfig, so it cannot tell them apart.
// Instead, the transport's Proxy func records every https:// proxy address it returns, and
// DialTLSContext, which net/http calls for the first TLS hop (the issuer when there is no
// proxy, the proxy when there is one), uses base's trust only for a recorded proxy address.
// The issuer is always verified against the bundle: through a proxy, net/http's own tunnel
// handshake uses transport.TLSClientConfig. A base with its own DialTLS hook is left as is.
func proxyAwareTLS(transport, base *http.Transport) {
	if base.Proxy == nil || base.DialTLSContext != nil || base.DialTLS != nil { //nolint:staticcheck // DialTLS is deprecated but still honoured by net/http.
		return
	}
	var proxies sync.Map
	baseProxy := base.Proxy
	transport.Proxy = func(req *http.Request) (*url.URL, error) {
		u, err := baseProxy(req)
		if err == nil && u != nil && u.Scheme == "https" {
			port := u.Port()
			if port == "" {
				port = "443"
			}
			proxies.Store(net.JoinHostPort(u.Hostname(), port), struct{}{})
		}
		return u, err
	}

	dial := base.DialContext
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	transport.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		var cfg *tls.Config
		if _, isProxy := proxies.Load(addr); isProxy {
			cfg = &tls.Config{MinVersion: tls.VersionTLS12}
			if base.TLSClientConfig != nil {
				cfg = base.TLSClientConfig.Clone()
			}
			cfg.NextProtos = nil // a proxy is spoken to in HTTP/1.1
		} else {
			cfg = transport.TLSClientConfig.Clone()
		}
		if cfg.ServerName == "" {
			host, _, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			cfg.ServerName = host
		}

		raw, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		// net/http applies TLSHandshakeTimeout only to its own handshakes.
		hctx := ctx
		if transport.TLSHandshakeTimeout > 0 {
			var cancel context.CancelFunc
			hctx, cancel = context.WithTimeout(ctx, transport.TLSHandshakeTimeout)
			defer cancel()
		}
		conn := tls.Client(raw, cfg)
		if err := conn.HandshakeContext(hctx); err != nil {
			_ = raw.Close()
			return nil, err
		}
		return conn, nil
	}
}
