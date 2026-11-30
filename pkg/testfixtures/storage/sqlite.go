package storage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/oklog/ulid/v2"
	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/require"

	"github.com/openfga/openfga/assets"
)

type sqliteTestContainer struct {
	path    string
	uri     string
	version int64
}

// NewSqliteTestContainer returns an implementation of the DatastoreTestContainer interface
// for SQLite.
func NewSqliteTestContainer() *sqliteTestContainer {
	return &sqliteTestContainer{}
}

func (m *sqliteTestContainer) GetDatabaseSchemaVersion() int64 {
	return m.version
}

// RunSqliteTestContainer creates a sqlite database file, and returns a
// bootstrapped implementation of the DatastoreTestContainer interface wired up for the
// Sqlite datastore engine.
func (m *sqliteTestContainer) RunSqliteTestDatabase(t testing.TB) DatastoreTestContainer {
	dbDir, err := os.MkdirTemp("", "openfga-test-sqlite-*")
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dbDir)) })

	m.path = filepath.Join(dbDir, "database.db")

	uri := m.GetConnectionURI(true)

	db, err := goose.OpenDBWithDriver("sqlite", uri)
	require.NoError(t, err)
	defer db.Close()

	err = goose.Up(db, assets.SqliteMigrationDir)
	require.NoError(t, err)
	version, err := goose.GetDBVersion(db)
	require.NoError(t, err)
	m.version = version

	err = db.Close()
	require.NoError(t, err)

	return m
}

// RunSqliteInMemoryTestDatabase creates a shared-cache in-memory sqlite database, migrates it, and
// returns a bootstrapped container. It keeps a connection pinned for the test's lifetime so the
// in-memory database (and its schema) survives pool churn in both the migration handle and any
// datastore later opened against the same uri.
func (m *sqliteTestContainer) RunSqliteInMemoryTestDatabase(t testing.TB) DatastoreTestContainer {
	m.uri = fmt.Sprintf("file:openfga_test_%s?mode=memory&cache=shared", ulid.Make().String())

	db, err := goose.OpenDBWithDriver("sqlite", m.uri)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	err = goose.Up(db, assets.SqliteMigrationDir)
	require.NoError(t, err)
	version, err := goose.GetDBVersion(db)
	require.NoError(t, err)
	m.version = version

	return m
}

// GetConnectionURI returns the sqlite connection uri for the running sqlite test container.
func (m *sqliteTestContainer) GetConnectionURI(includeCredentials bool) string {
	if m.uri != "" {
		return m.uri
	}
	return fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)", m.path)
}

func (m *sqliteTestContainer) GetUsername() string {
	return ""
}

func (m *sqliteTestContainer) GetPassword() string {
	return ""
}

func (m *sqliteTestContainer) CreateSecondary(t testing.TB) error {
	return nil
}

func (m *sqliteTestContainer) GetSecondaryConnectionURI(includeCredentials bool) string {
	return ""
}
