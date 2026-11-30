package sqlite_test

import (
	"context"
	"database/sql"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openfga/openfga/pkg/storage/adapter"
	"github.com/openfga/openfga/pkg/storage/adapter/query"
	"github.com/openfga/openfga/pkg/storage/adapter/sqlite"
)

// scanAll scans every row into fresh destinations and dereferences them, stopping at the first
// error.
func scanAll(rows adapter.Rows, newDest func() []any) ([][]any, error) {
	defer rows.Close()
	var out [][]any
	for rows.Next() {
		dest := newDest()
		if err := rows.Scan(dest...); err != nil {
			return out, err
		}
		vals := make([]any, len(dest))
		for i, d := range dest {
			vals[i] = reflect.ValueOf(d).Elem().Interface()
		}
		out = append(out, vals)
	}
	return out, rows.Err()
}

// Buffered rows must scan exactly like the driver's rows for every column and destination type
// the Querier path uses.
func TestStaticRowsMatchDriverScan(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	_, err = db.Exec("CREATE TABLE tuple (object_id TEXT, relation TEXT, condition_context BLOB)")
	require.NoError(t, err)
	_, err = db.Exec(`INSERT INTO tuple VALUES ('doc:1', 'viewer', x'0102'), ('doc:2', NULL, NULL), ('', '', x'')`)
	require.NoError(t, err)

	a := query.NewTuple("a")
	stmt := query.Select(a.ObjectID(), a.ObjectRelation(), a.ConditionContext(), query.Lit[int64](7)).From(a)
	q := sqlite.New(db)

	dests := map[string]struct {
		newDest func() []any
		wantErr bool
	}{
		"string, NullString, bytes, int64": {newDest: func() []any {
			return []any{new(string), new(sql.NullString), new([]byte), new(int64)}
		}},
		"bytes, bytes, NullString, int64": {newDest: func() []any {
			return []any{new([]byte), new([]byte), new(sql.NullString), new(int64)}
		}},
		"NULL into string": {wantErr: true, newDest: func() []any {
			return []any{new(string), new(string), new([]byte), new(int64)}
		}},
	}
	for name, tc := range dests {
		t.Run(name, func(t *testing.T) {
			rows, err := q.Execute(context.Background(), stmt)
			require.NoError(t, err)
			direct, directErr := scanAll(rows, tc.newDest)

			rows, err = q.Execute(context.Background(), stmt)
			require.NoError(t, err)
			data, err := adapter.BufferRows(rows, len(stmt.Select.Columns))
			require.NoError(t, err)
			buffered, bufferedErr := scanAll(adapter.NewStaticRows(data), tc.newDest)

			if tc.wantErr {
				require.Error(t, directErr)
				require.Error(t, bufferedErr)
			} else {
				require.NoError(t, directErr)
				require.NoError(t, bufferedErr)
			}
			require.Equal(t, direct, buffered)
			require.NotEmpty(t, direct)
		})
	}
}
