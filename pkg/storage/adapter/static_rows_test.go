package adapter

import (
	"database/sql"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// sliceRows is a Rows over data that scans into *any, as drivers do.
type sliceRows struct {
	data     [][]any
	pos      int
	scanErr  error
	err      error
	closeErr error
	closed   int
}

func (r *sliceRows) Next() bool {
	if r.pos >= len(r.data) {
		return false
	}
	r.pos++
	return true
}

func (r *sliceRows) Scan(dest ...any) error {
	if r.scanErr != nil {
		return r.scanErr
	}
	for i, d := range dest {
		*d.(*any) = r.data[r.pos-1][i]
	}
	return nil
}

func (r *sliceRows) Close() error { r.closed++; return r.closeErr }
func (r *sliceRows) Err() error   { return r.err }

func TestStaticRowsCursor(t *testing.T) {
	r := NewStaticRows([][]any{{"a", int64(1)}, {"b", int64(2)}})

	var s string
	var n int64
	require.Error(t, r.Scan(&s, &n), "Scan before Next")

	var got []string
	for r.Next() {
		require.NoError(t, r.Scan(&s, &n))
		got = append(got, s)
	}
	require.Equal(t, []string{"a", "b"}, got)
	require.Equal(t, int64(2), n)
	require.False(t, r.Next())
	require.Error(t, r.Scan(&s, &n), "Scan after the last row")
	require.NoError(t, r.Err())
	require.NoError(t, r.Close())
}

func TestStaticRowsScanArgumentCount(t *testing.T) {
	r := NewStaticRows([][]any{{"a", "b"}})
	require.True(t, r.Next())
	var s string
	require.ErrorContains(t, r.Scan(&s), "expected 2 destination arguments")
}

func TestStaticRowsEmpty(t *testing.T) {
	for _, data := range [][][]any{nil, {}} {
		r := NewStaticRows(data)
		require.False(t, r.Next())
		require.NoError(t, r.Err())
	}
}

func TestAssign(t *testing.T) {
	ok := []struct {
		name string
		src  any
		dest func() any
		want any
	}{
		{"string to string", "x", func() any { return new(string) }, "x"},
		{"bytes to string", []byte("x"), func() any { return new(string) }, "x"},
		{"bytes to bytes", []byte("x"), func() any { return new([]byte) }, []byte("x")},
		{"empty bytes stay non-nil", []byte{}, func() any { return new([]byte) }, []byte{}},
		{"string to bytes", "x", func() any { return new([]byte) }, []byte("x")},
		{"null to bytes", nil, func() any { return new([]byte) }, []byte(nil)},
		{"string to NullString", "x", func() any { return new(sql.NullString) }, sql.NullString{String: "x", Valid: true}},
		{"bytes to NullString", []byte("x"), func() any { return new(sql.NullString) }, sql.NullString{String: "x", Valid: true}},
		{"null to NullString", nil, func() any { return &sql.NullString{String: "stale", Valid: true} }, sql.NullString{}},
		{"int64 to int64", int64(-7), func() any { return new(int64) }, int64(-7)},
		{"int32 to int64", int32(-7), func() any { return new(int64) }, int64(-7)},
		{"int16 to int64", int16(-7), func() any { return new(int64) }, int64(-7)},
	}
	for _, tc := range ok {
		t.Run(tc.name, func(t *testing.T) {
			d := tc.dest()
			require.NoError(t, assign(d, tc.src))
			switch v := d.(type) {
			case *string:
				require.Equal(t, tc.want, *v)
			case *[]byte:
				require.Equal(t, tc.want, *v)
			case *sql.NullString:
				require.Equal(t, tc.want, *v)
			case *int64:
				require.Equal(t, tc.want, *v)
			}
		})
	}

	unsupported := []struct {
		name string
		src  any
		dest any
	}{
		{"null to string", nil, new(string)},
		{"int to string", int64(1), new(string)},
		{"int to NullString", int64(1), new(sql.NullString)},
		{"null to int64", nil, new(int64)},
		{"string to int64", "1", new(int64)},
		{"uint64 to int64", uint64(1), new(int64)},
		{"float to int64", 1.0, new(int64)},
		{"to any", "x", new(any)},
		{"to RawBytes", []byte("x"), new(sql.RawBytes)},
		{"to bool", true, new(bool)},
		{"non-pointer destination", "x", ""},
	}
	for _, tc := range unsupported {
		t.Run("unsupported/"+tc.name, func(t *testing.T) {
			require.ErrorIs(t, assign(tc.dest, tc.src), ErrUnsupportedScan)
		})
	}
}

func TestStaticRowsDoNotShareBytes(t *testing.T) {
	data := [][]any{{[]byte("abc")}}
	r1, r2 := NewStaticRows(data), NewStaticRows(data)

	require.True(t, r1.Next())
	var b []byte
	require.NoError(t, r1.Scan(&b))
	b[0] = 'X'

	require.True(t, r2.Next())
	var b2 []byte
	require.NoError(t, r2.Scan(&b2))
	require.Equal(t, []byte("abc"), b2)
	require.Equal(t, []byte("abc"), data[0][0])
}

func TestStaticRowsConcurrentCursors(t *testing.T) {
	data := make([][]any, 100)
	for i := range data {
		data[i] = []any{[]byte{byte(i)}, int64(i)}
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			r := NewStaticRows(data)
			var i int64
			for r.Next() {
				var b []byte
				var n int64
				if err := r.Scan(&b, &n); err != nil || n != i || b[0] != byte(i) {
					t.Errorf("row %d: got (%v, %d, %v)", i, b, n, err)
					return
				}
				b[0] = 0xFF
				i++
			}
			if i != int64(len(data)) {
				t.Errorf("read %d rows, want %d", i, len(data))
			}
		})
	}
	wg.Wait()
}

func TestBufferRows(t *testing.T) {
	t.Run("reads every row and closes", func(t *testing.T) {
		rows := &sliceRows{data: [][]any{{"a", nil}, {"b", []byte("c")}}}
		data, err := BufferRows(rows, 2)
		require.NoError(t, err)
		require.Equal(t, [][]any{{"a", nil}, {"b", []byte("c")}}, data)
		require.Equal(t, 1, rows.closed)
	})

	t.Run("rows are independent slices", func(t *testing.T) {
		data, err := BufferRows(&sliceRows{data: [][]any{{"a"}, {"b"}}}, 1)
		require.NoError(t, err)
		data[0][0] = "changed"
		require.Equal(t, "b", data[1][0])
	})

	t.Run("no rows", func(t *testing.T) {
		data, err := BufferRows(&sliceRows{}, 1)
		require.NoError(t, err)
		require.Empty(t, data)
	})

	errBoom := errors.New("boom")
	for name, rows := range map[string]*sliceRows{
		"scan error":  {data: [][]any{{"a"}}, scanErr: errBoom},
		"rows error":  {data: [][]any{{"a"}}, err: errBoom},
		"close error": {data: [][]any{{"a"}}, closeErr: errBoom},
	} {
		t.Run(name, func(t *testing.T) {
			data, err := BufferRows(rows, 1)
			require.ErrorIs(t, err, errBoom)
			require.Nil(t, data)
			require.Equal(t, 1, rows.closed)
		})
	}
}
