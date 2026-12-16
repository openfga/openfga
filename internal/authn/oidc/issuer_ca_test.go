package oidc

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	jwt "github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/openfga/openfga/pkg/logger"
)

// testCA is a throwaway certificate authority that signs the TLS certificate of a
// test issuer, standing in for a private CA such as a SPIFFE/SPIRE trust domain.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newTestCA(t *testing.T, name string) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return &testCA{cert: cert, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// serverCert issues a 127.0.0.1 serving certificate signed by the CA.
func (ca *testCA) serverCert(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: "issuer"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// newJWKSTLSTestServer is newJWKSTestServer served over TLS with a certificate that
// can be swapped at runtime, so a test can re-sign the issuer with a new CA.
func newJWKSTLSTestServer(t *testing.T, initial map[string]*rsa.PublicKey, cert tls.Certificate) (*jwksTestServer, *atomic.Pointer[tls.Certificate]) {
	t.Helper()
	// Reuse the plain server's handlers (they read j.server.URL at request time),
	// served by a TLS server instead.
	j := newJWKSTestServer(initial)
	handler := j.server.Config.Handler
	j.server.Close()

	current := &atomic.Pointer[tls.Certificate]{}
	current.Store(&cert)
	j.server = httptest.NewUnstartedServer(handler)
	// GetConfigForClient, not GetCertificate: StartTLS fills Certificates with its own
	// test certificate, which crypto/tls prefers over GetCertificate when the client
	// sends no SNI (as for 127.0.0.1).
	j.server.TLS = &tls.Config{
		MinVersion: tls.VersionTLS12,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{*current.Load()}}, nil
		},
	}
	j.server.StartTLS()
	t.Cleanup(j.close)
	return j, current
}

func writeCAFile(t *testing.T, path string, pemBytes []byte) {
	t.Helper()
	// Write-then-rename, as a mounted Secret or ConfigMap rotates.
	tmp := path + ".tmp"
	require.NoError(t, os.WriteFile(tmp, pemBytes, 0o600))
	require.NoError(t, os.Rename(tmp, path))
}

func TestNewRemoteOidcAuthenticator_IssuerCAFile(t *testing.T) {
	withRealFetchJWK(t)

	ca := newTestCA(t, "private-ca")
	privKey, pubKey := generateJWTSignatureKeys()
	server, _ := newJWKSTLSTestServer(t, map[string]*rsa.PublicKey{"kid_1": pubKey}, ca.serverCert(t))
	issuer := server.server.URL

	t.Run("without_the_CA_file_the_issuer_is_untrusted", func(t *testing.T) {
		_, err := NewRemoteOidcAuthenticator(issuer, nil, "aud", nil, nil)
		require.Error(t, err)
		require.ErrorContains(t, err, "certificate signed by unknown authority")
	})

	t.Run("with_the_CA_file_tokens_are_accepted", func(t *testing.T) {
		caFile := filepath.Join(t.TempDir(), "ca.pem")
		writeCAFile(t, caFile, ca.pem)

		oidc, err := NewRemoteOidcAuthenticator(issuer, nil, "aud", nil, nil, WithIssuerCAFile(caFile))
		require.NoError(t, err)
		t.Cleanup(oidc.Close)

		token := generateJWT(privKey, "kid_1", jwt.MapClaims{
			"iss": issuer,
			"aud": "aud",
			"sub": "some-user",
			"exp": time.Now().Add(10 * time.Minute).Unix(),
		})
		_, err = oidc.Authenticate(generateContext(token))
		require.NoError(t, err)
	})

	t.Run("a_missing_CA_file_is_an_error", func(t *testing.T) {
		_, err := NewRemoteOidcAuthenticator(issuer, nil, "aud", nil, nil,
			WithIssuerCAFile(filepath.Join(t.TempDir(), "absent.pem")))
		require.ErrorIs(t, err, ErrIssuerCAFile)
	})

	t.Run("a_CA_file_with_no_certificate_is_an_error", func(t *testing.T) {
		caFile := filepath.Join(t.TempDir(), "ca.pem")
		writeCAFile(t, caFile, []byte("not a certificate"))
		_, err := NewRemoteOidcAuthenticator(issuer, nil, "aud", nil, nil, WithIssuerCAFile(caFile))
		require.ErrorIs(t, err, ErrIssuerCAFile)
	})
}

// TestRemoteOidcAuthenticator_IssuerCAFileRotation re-signs the issuer with a new CA
// and replaces the CA file, then presents a token from a newly added key. The JWKS
// refresh that the unknown kid triggers must succeed against the new CA without
// constructing a new authenticator.
func TestRemoteOidcAuthenticator_IssuerCAFileRotation(t *testing.T) {
	withRealFetchJWK(t)

	oldCA := newTestCA(t, "old-ca")
	newCA := newTestCA(t, "new-ca")
	_, pubKey1 := generateJWTSignatureKeys()
	privKey2, pubKey2 := generateJWTSignatureKeys()

	server, cert := newJWKSTLSTestServer(t, map[string]*rsa.PublicKey{"kid_1": pubKey1}, oldCA.serverCert(t))
	issuer := server.server.URL

	caFile := filepath.Join(t.TempDir(), "ca.pem")
	writeCAFile(t, caFile, oldCA.pem)

	oidc, err := NewRemoteOidcAuthenticator(issuer, nil, "aud", nil, nil, WithIssuerCAFile(caFile))
	require.NoError(t, err)
	t.Cleanup(oidc.Close)

	// Rotate: the issuer now presents a certificate from the new CA, the CA file
	// carries only the new CA, and the issuer publishes a new signing key.
	newCert := newCA.serverCert(t)
	cert.Store(&newCert)
	// An issuer that re-keys restarts its listener; drop the keep-alive connections
	// so the next fetch performs a fresh handshake against the new certificate.
	server.server.CloseClientConnections()
	writeCAFile(t, caFile, newCA.pem)
	server.setKey("kid_2", pubKey2)
	hitsBefore := server.hits()

	token := generateJWT(privKey2, "kid_2", jwt.MapClaims{
		"iss": issuer,
		"aud": "aud",
		"sub": "some-user",
		"exp": time.Now().Add(10 * time.Minute).Unix(),
	})
	require.Eventually(t, func() bool {
		_, err := oidc.Authenticate(generateContext(token))
		return err == nil
	}, 5*time.Second, 50*time.Millisecond, "expected the JWKS refresh to trust the rotated CA")
	require.Greater(t, server.hits(), hitsBefore)
}

func TestParseCABundle(t *testing.T) {
	ca1 := newTestCA(t, "ca-1")
	ca2 := newTestCA(t, "ca-2")
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: []byte("not-a-key")})

	t.Run("several_certificates", func(t *testing.T) {
		_, n, err := parseCABundle(append(append([]byte{}, ca1.pem...), ca2.pem...))
		require.NoError(t, err)
		require.Equal(t, 2, n)
	})
	t.Run("a_non_certificate_block_is_rejected", func(t *testing.T) {
		_, _, err := parseCABundle(append(append([]byte{}, ca1.pem...), keyPEM...))
		require.ErrorIs(t, err, ErrIssuerCAFile)
	})
	t.Run("a_certificate_that_does_not_parse_is_rejected", func(t *testing.T) {
		bad := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("garbage")})
		_, _, err := parseCABundle(append(append([]byte{}, ca1.pem...), bad...))
		require.ErrorIs(t, err, ErrIssuerCAFile)
	})
	t.Run("trailing_data_is_rejected", func(t *testing.T) {
		_, _, err := parseCABundle(append(append([]byte{}, ca1.pem...), []byte("-----BEGIN CERTIFI")...))
		require.ErrorIs(t, err, ErrIssuerCAFile)
	})
	t.Run("surrounding_whitespace_is_accepted", func(t *testing.T) {
		_, n, err := parseCABundle(append(append([]byte("\n\n"), ca1.pem...), []byte("\n  \n")...))
		require.NoError(t, err)
		require.Equal(t, 1, n)
	})
	t.Run("an_empty_file_is_rejected", func(t *testing.T) {
		_, _, err := parseCABundle(nil)
		require.ErrorIs(t, err, ErrIssuerCAFile)
	})
	t.Run("leading_data_is_rejected", func(t *testing.T) {
		_, _, err := parseCABundle(append([]byte("garbage\n"), ca1.pem...))
		require.ErrorIs(t, err, ErrIssuerCAFile)
	})
	t.Run("data_between_blocks_is_rejected", func(t *testing.T) {
		_, _, err := parseCABundle(append(append(append([]byte{}, ca1.pem...), []byte("garbage\n")...), ca2.pem...))
		require.ErrorIs(t, err, ErrIssuerCAFile)
	})
	t.Run("a_malformed_block_before_a_valid_one_is_rejected", func(t *testing.T) {
		malformed := []byte("-----BEGIN CERTIFICATE-----\n!!!not base64!!!\n-----END CERTIFICATE-----\n")
		_, _, err := parseCABundle(append(malformed, ca1.pem...))
		require.ErrorIs(t, err, ErrIssuerCAFile)
	})
}

// TestCAFileTransport_KeepsLastGoodBundle covers rotation failures after the first load: an
// unreadable or invalid file keeps the previous transport and logs a warning, and a valid
// replacement is picked up.
func TestCAFileTransport_KeepsLastGoodBundle(t *testing.T) {
	ca1 := newTestCA(t, "ca-1")
	ca2 := newTestCA(t, "ca-2")
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	writeCAFile(t, caFile, ca1.pem)

	const keptWarning = "OIDC issuer CA file could not be loaded, keeping the previous CA bundle"
	core, logs := observer.New(zap.InfoLevel)
	base := &http.Transport{MaxIdleConnsPerHost: 7}
	tr, err := newCAFileTransport(caFile, base, &logger.ZapLogger{Logger: zap.New(core)})
	require.NoError(t, err)
	first, err := tr.current()
	require.NoError(t, err)
	require.Equal(t, 1, logs.FilterMessage("OIDC issuer CA bundle loaded").Len())
	require.Equal(t, 7, first.MaxIdleConnsPerHost, "the CA transport must clone the base transport")

	t.Run("an_unchanged_file_reuses_the_transport", func(t *testing.T) {
		got, err := tr.current()
		require.NoError(t, err)
		require.Same(t, first, got)
	})

	t.Run("an_unreadable_file_keeps_the_previous_bundle", func(t *testing.T) {
		warned := logs.FilterMessage(keptWarning).Len()
		require.NoError(t, os.Remove(caFile))
		got, err := tr.current()
		require.NoError(t, err)
		require.Same(t, first, got)
		require.Equal(t, warned+1, logs.FilterMessage(keptWarning).Len())
	})

	t.Run("an_invalid_file_keeps_the_previous_bundle", func(t *testing.T) {
		warned := logs.FilterMessage(keptWarning).Len()
		writeCAFile(t, caFile, []byte("not a certificate"))
		got, err := tr.current()
		require.NoError(t, err)
		require.Same(t, first, got)
		require.Equal(t, warned+1, logs.FilterMessage(keptWarning).Len())
	})

	t.Run("a_valid_replacement_is_loaded", func(t *testing.T) {
		loaded := logs.FilterMessage("OIDC issuer CA bundle loaded").Len()
		writeCAFile(t, caFile, ca2.pem)
		got, err := tr.current()
		require.NoError(t, err)
		require.NotSame(t, first, got)
		require.Equal(t, loaded+1, logs.FilterMessage("OIDC issuer CA bundle loaded").Len())
	})
}

// TestCAFileTransport_OverlappingReloadsKeepTheNewerBundle holds one reload inside its file read
// while the file is rotated again and a second reload starts. The second reload must not finish
// first and then be overwritten by the slower, older read.
func TestCAFileTransport_OverlappingReloadsKeepTheNewerBundle(t *testing.T) {
	ca1 := newTestCA(t, "ca-1")
	ca2 := newTestCA(t, "ca-2")
	ca3 := newTestCA(t, "ca-3")
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	writeCAFile(t, caFile, ca1.pem)

	tr, err := newCAFileTransport(caFile, &http.Transport{}, logger.NewNoopLogger())
	require.NoError(t, err)

	started := make(chan struct{})
	release := make(chan struct{})
	var first atomic.Bool
	tr.readFile = func(path string) ([]byte, error) {
		b, err := os.ReadFile(path)
		if first.CompareAndSwap(false, true) {
			close(started)
			<-release
		}
		return b, err
	}

	writeCAFile(t, caFile, ca2.pem)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = tr.current() // reads ca-2, then waits
	}()
	<-started
	writeCAFile(t, caFile, ca3.pem)
	second := make(chan struct{})
	go func() {
		defer wg.Done()
		defer close(second)
		_, _ = tr.current() // reads ca-3
	}()
	// Give an unserialized second reload time to finish before the first is released. A slow
	// machine can only make this test pass when it should fail, never the reverse.
	select {
	case <-second:
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	wg.Wait()

	tr.mu.Lock()
	defer tr.mu.Unlock()
	require.Equal(t, ca3.pem, tr.pem, "an older read must not replace a newer bundle")
}

// newConnectProxy starts an https:// forward proxy that tunnels CONNECT requests, serving a
// certificate from ca, and counts the tunnels it opened.
func newConnectProxy(t *testing.T, ca *testCA) (*url.URL, *atomic.Int32) {
	t.Helper()
	var tunnels atomic.Int32
	proxy := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "CONNECT only", http.StatusMethodNotAllowed)
			return
		}
		upstream, err := net.Dial("tcp", r.Host)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			_ = upstream.Close()
			http.Error(w, "no hijack", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
		client, _, err := hijacker.Hijack()
		if err != nil {
			_ = upstream.Close()
			return
		}
		tunnels.Add(1)
		go func() { _, _ = io.Copy(upstream, client); _ = upstream.Close() }()
		go func() { _, _ = io.Copy(client, upstream); _ = client.Close() }()
	}))
	cert := ca.serverCert(t)
	proxy.TLS = &tls.Config{
		MinVersion: tls.VersionTLS12,
		NextProtos: []string{"http/1.1"},
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			return &tls.Config{MinVersion: tls.VersionTLS12, NextProtos: []string{"http/1.1"}, Certificates: []tls.Certificate{cert}}, nil
		},
	}
	proxy.StartTLS()
	t.Cleanup(proxy.Close)
	u, err := url.Parse(proxy.URL)
	require.NoError(t, err)
	return u, &tunnels
}

// TestCAFileTransport_HTTPSProxyKeepsTheBaseTrust sends the issuer fetch through an https://
// proxy whose certificate the base transport trusts (standing in for the system roots) but the
// issuer bundle does not. The proxy's handshake must use the base trust, and the issuer's, made
// through the tunnel, must still use the bundle.
func TestCAFileTransport_HTTPSProxyKeepsTheBaseTrust(t *testing.T) {
	issuerCA := newTestCA(t, "issuer-ca")
	proxyCA := newTestCA(t, "proxy-ca")
	proxyURL, tunnels := newConnectProxy(t, proxyCA)

	baseRoots := x509.NewCertPool()
	baseRoots.AddCert(proxyCA.cert)
	newClient := func(t *testing.T) *http.Client {
		t.Helper()
		caFile := filepath.Join(t.TempDir(), "ca.pem")
		writeCAFile(t, caFile, issuerCA.pem)
		base := &http.Transport{
			Proxy:             http.ProxyURL(proxyURL),
			TLSClientConfig:   &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: baseRoots},
			ForceAttemptHTTP2: true,
		}
		tr, err := newCAFileTransport(caFile, base, logger.NewNoopLogger())
		require.NoError(t, err)
		t.Cleanup(func() {
			if cur, err := tr.current(); err == nil {
				cur.CloseIdleConnections()
			}
		})
		return &http.Client{Transport: tr, Timeout: 10 * time.Second}
	}

	t.Run("an_issuer_signed_by_the_bundle_is_reached_through_the_proxy", func(t *testing.T) {
		_, pubKey := generateJWTSignatureKeys()
		server, _ := newJWKSTLSTestServer(t, map[string]*rsa.PublicKey{"kid_1": pubKey}, issuerCA.serverCert(t))
		before := tunnels.Load()
		res, err := newClient(t).Get(server.server.URL + "/.well-known/openid-configuration")
		require.NoError(t, err)
		_ = res.Body.Close()
		require.Equal(t, http.StatusOK, res.StatusCode)
		require.Greater(t, tunnels.Load(), before, "the request must go through the proxy")
	})

	t.Run("an_issuer_trusted_only_by_the_base_is_still_refused", func(t *testing.T) {
		_, pubKey := generateJWTSignatureKeys()
		server, _ := newJWKSTLSTestServer(t, map[string]*rsa.PublicKey{"kid_1": pubKey}, proxyCA.serverCert(t))
		_, err := newClient(t).Get(server.server.URL + "/.well-known/openid-configuration")
		require.ErrorContains(t, err, "certificate signed by unknown authority")
	})
}
