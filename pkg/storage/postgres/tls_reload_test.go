package postgres

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/openfga/openfga/pkg/logger"
	"github.com/openfga/openfga/pkg/storage/sqlcommon"
)

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newTestCA(t *testing.T, name string) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return &testCA{cert: cert, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// issue returns a PEM certificate and key for commonName, valid as a localhost server and as a client.
func (ca *testCA) issue(t *testing.T, commonName string) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"localhost"},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}, ca.cert, &key.PublicKey, ca.key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

// fakePostgres speaks enough of the Postgres protocol over TLS to answer a ping.
type fakePostgres struct {
	port       int
	clientAuth tls.ClientAuthType
	cert       atomic.Pointer[tls.Certificate]
	lastClient atomic.Pointer[string] // common name of the last client certificate, if any
}

func newFakePostgres(t *testing.T, ca *testCA, clientAuth tls.ClientAuthType) *fakePostgres {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })

	s := &fakePostgres{port: l.Addr().(*net.TCPAddr).Port, clientAuth: clientAuth}
	s.useCertFrom(t, ca)
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go s.serve(conn)
		}
	}()
	return s
}

// useCertFrom makes later handshakes present a server certificate signed by ca.
func (s *fakePostgres) useCertFrom(t *testing.T, ca *testCA) {
	t.Helper()
	cert, err := tls.X509KeyPair(ca.issue(t, "localhost"))
	require.NoError(t, err)
	s.cert.Store(&cert)
}

func (s *fakePostgres) serve(conn net.Conn) {
	defer conn.Close()
	if _, err := pgproto3.NewBackend(conn, conn).ReceiveStartupMessage(); err != nil { // SSLRequest
		return
	}
	if _, err := conn.Write([]byte("S")); err != nil {
		return
	}

	tlsConn := tls.Server(conn, &tls.Config{Certificates: []tls.Certificate{*s.cert.Load()}, ClientAuth: s.clientAuth})
	if err := tlsConn.Handshake(); err != nil {
		return
	}
	if peers := tlsConn.ConnectionState().PeerCertificates; len(peers) > 0 {
		s.lastClient.Store(&peers[0].Subject.CommonName)
	}

	backend := pgproto3.NewBackend(tlsConn, tlsConn)
	startup, err := backend.ReceiveStartupMessage()
	if err != nil {
		return
	}
	// Like a real server, reject pool settings, which only the client understands.
	if msg, ok := startup.(*pgproto3.StartupMessage); ok {
		for name := range msg.Parameters {
			if strings.HasPrefix(name, "pool_") {
				backend.Send(&pgproto3.ErrorResponse{
					Severity: "FATAL",
					Code:     "42704",
					Message:  fmt.Sprintf("unrecognized configuration parameter %q", name),
				})
				_ = backend.Flush()
				return
			}
		}
	}
	backend.Send(&pgproto3.AuthenticationOk{})
	backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	if err := backend.Flush(); err != nil {
		return
	}
	for {
		msg, err := backend.Receive()
		if err != nil {
			return
		}
		if _, ok := msg.(*pgproto3.Query); ok {
			backend.Send(&pgproto3.EmptyQueryResponse{})
			backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
			if err := backend.Flush(); err != nil {
				return
			}
		}
	}
}

func newTLSTestPool(t *testing.T, uri string, l logger.Logger) *pgxpool.Pool {
	t.Helper()
	cfg, err := parseConfig(uri, false, sqlcommon.NewConfig(sqlcommon.WithLogger(l)))
	require.NoError(t, err)
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

// pingNewConn drops the pooled connections, as reaching the max lifetime would, and pings on a new one.
func pingNewConn(pool *pgxpool.Pool) error {
	pool.Reset()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return pool.Ping(ctx)
}

func TestRootCAReload(t *testing.T) {
	t.Setenv("PGPASSFILE", filepath.Join(t.TempDir(), "none"))
	oldCA, newCA := newTestCA(t, "old"), newTestCA(t, "new")

	setup := func(t *testing.T, clientAuth tls.ClientAuthType) (server *fakePostgres, dir, caFile string) {
		t.Helper()
		dir = t.TempDir()
		caFile = filepath.Join(dir, "ca.crt")
		require.NoError(t, os.WriteFile(caFile, oldCA.pem, 0o600))
		return newFakePostgres(t, oldCA, clientAuth), dir, caFile
	}

	uris := map[string]string{
		"verify_full": "postgres://user@localhost:%d/db?sslmode=verify-full&sslrootcert=%s",
		"verify_ca":   "postgres://user@localhost:%d/db?sslmode=verify-ca&sslrootcert=%s",
		// The first host is a socket that does not exist, so only the fallback host uses TLS.
		"fallback_host": "postgres://user@/db?host=/nonexistent,localhost&port=%d&sslmode=verify-full&sslrootcert=%s",
		// Pool settings must not reach the server as runtime parameters.
		"pool_settings": "postgres://user@localhost:%d/db?pool_max_conns=3&sslmode=verify-full&sslrootcert=%s",
	}
	for name, uri := range uris {
		t.Run(name+"_trusts_rotated_ca", func(t *testing.T) {
			server, _, caFile := setup(t, tls.NoClientCert)
			pool := newTLSTestPool(t, fmt.Sprintf(uri, server.port, caFile), logger.NewNoopLogger())
			require.NoError(t, pingNewConn(pool))

			require.NoError(t, os.WriteFile(caFile, newCA.pem, 0o600))
			require.ErrorContains(t, pingNewConn(pool), "unknown authority", "the replaced CA must no longer be trusted")

			server.useCertFrom(t, newCA)
			require.NoError(t, pingNewConn(pool))
		})
	}

	t.Run("keeps_client_certificate_reload", func(t *testing.T) {
		server, dir, caFile := setup(t, tls.RequireAnyClientCert)
		certFile, keyFile := filepath.Join(dir, "client.crt"), filepath.Join(dir, "client.key")
		writeClientCert := func(ca *testCA, commonName string) {
			certPEM, keyPEM := ca.issue(t, commonName)
			require.NoError(t, os.WriteFile(certFile, certPEM, 0o600))
			require.NoError(t, os.WriteFile(keyFile, keyPEM, 0o600))
		}
		writeClientCert(oldCA, "client-1")
		uri := fmt.Sprintf("postgres://user@localhost:%d/db?sslmode=verify-full&sslrootcert=%s&sslcert=%s&sslkey=%s",
			server.port, caFile, certFile, keyFile)
		pool := newTLSTestPool(t, uri, logger.NewNoopLogger())
		require.NoError(t, pingNewConn(pool))
		require.Equal(t, "client-1", *server.lastClient.Load())

		require.NoError(t, os.WriteFile(caFile, newCA.pem, 0o600))
		server.useCertFrom(t, newCA)
		writeClientCert(newCA, "client-2")
		require.NoError(t, pingNewConn(pool))
		require.Equal(t, "client-2", *server.lastClient.Load())
	})

	t.Run("keeps_last_good_ca_when_file_is_unusable", func(t *testing.T) {
		server, _, caFile := setup(t, tls.NoClientCert)
		core, logs := observer.New(zap.WarnLevel)
		uri := fmt.Sprintf("postgres://user:s3cret@localhost:%d/db?sslmode=verify-full&sslrootcert=%s", server.port, caFile)
		pool := newTLSTestPool(t, uri, &logger.ZapLogger{Logger: zap.New(core)})

		// Rotate once, so that the last good CA is not the one loaded at startup.
		require.NoError(t, os.WriteFile(caFile, newCA.pem, 0o600))
		server.useCertFrom(t, newCA)
		require.NoError(t, pingNewConn(pool))
		require.Zero(t, logs.Len())

		require.NoError(t, os.WriteFile(caFile, []byte("not a certificate"), 0o600))
		require.NoError(t, pingNewConn(pool))
		require.NoError(t, os.Remove(caFile))
		require.NoError(t, pingNewConn(pool))

		require.NotZero(t, logs.Len())
		for _, entry := range logs.All() {
			require.NotContains(t, fmt.Sprint(entry.Message, entry.ContextMap()), "s3cret")
		}
	})

	t.Run("keeps_verifying_when_ca_setting_is_removed", func(t *testing.T) {
		server, dir, caFile := setup(t, tls.NoClientCert)
		serviceFile := filepath.Join(dir, "pg_service.conf")
		// With a CA, sslmode=require verifies the server. Without one, it does not.
		service := fmt.Sprintf("[fga]\nhost=localhost\nport=%d\nuser=user\nsslmode=require\n", server.port)
		require.NoError(t, os.WriteFile(serviceFile, []byte(service+"sslrootcert="+caFile+"\n"), 0o600))
		pool := newTLSTestPool(t, fmt.Sprintf("postgres:///db?service=fga&servicefile=%s", serviceFile), logger.NewNoopLogger())
		require.NoError(t, pingNewConn(pool))

		require.NoError(t, os.WriteFile(serviceFile, []byte(service), 0o600))
		require.NoError(t, pingNewConn(pool))
		server.useCertFrom(t, newCA)
		require.ErrorContains(t, pingNewConn(pool), "unknown authority")
	})
}
