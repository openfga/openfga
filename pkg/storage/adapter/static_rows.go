package adapter

import (
	"bytes"
	"database/sql"
	"errors"
	"fmt"
)

var ErrUnsupportedScan = errors.New("adapter: unsupported scan")

var _ Rows = (*StaticRows)(nil)

// StaticRows is a Rows over rows held in memory, one []any of driver values per row. The data may
// be shared between StaticRows but must not be modified.
type StaticRows struct {
	data [][]any
	pos  int
}

func NewStaticRows(data [][]any) *StaticRows {
	return &StaticRows{data: data}
}

func (r *StaticRows) Next() bool {
	if r.pos >= len(r.data) {
		r.pos = len(r.data) + 1 // past the end, so Scan fails as it would on a driver's Rows
		return false
	}
	r.pos++
	return true
}

func (r *StaticRows) Scan(dest ...any) error {
	if r.pos == 0 || r.pos > len(r.data) {
		return errors.New("adapter: Scan called without a current row")
	}
	row := r.data[r.pos-1]
	if len(dest) != len(row) {
		return fmt.Errorf("adapter: expected %d destination arguments in Scan, not %d", len(row), len(dest))
	}
	for i, d := range dest {
		if err := assign(d, row[i]); err != nil {
			return fmt.Errorf("adapter: Scan column index %d: %w", i, err)
		}
	}
	return nil
}

func (r *StaticRows) Close() error { return nil }

func (r *StaticRows) Err() error { return nil }

// BufferRows reads every row of rows, which has cols columns, into memory and closes rows.
// Backends must return values they no longer reference when scanning into *any.
func BufferRows(rows Rows, cols int) (data [][]any, err error) {
	defer func() {
		if cerr := rows.Close(); err == nil && cerr != nil {
			data, err = nil, cerr
		}
	}()
	ptrs := make([]any, cols)
	for rows.Next() {
		vals := make([]any, cols)
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		data = append(data, vals)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return data, nil
}

// assign copies []byte out so no caller can modify the shared data.
func assign(dest, src any) error {
	switch d := dest.(type) {
	case *string:
		switch s := src.(type) {
		case string:
			*d = s
			return nil
		case []byte:
			*d = string(s)
			return nil
		}
	case *[]byte:
		switch s := src.(type) {
		case []byte:
			*d = bytes.Clone(s)
			return nil
		case string:
			*d = []byte(s)
			return nil
		case nil:
			*d = nil
			return nil
		}
	case *sql.NullString:
		switch src.(type) {
		case string, []byte, nil:
			return d.Scan(src)
		}
	case *int64:
		switch s := src.(type) {
		case int64:
			*d = s
			return nil
		case int32:
			*d = int64(s)
			return nil
		case int16:
			*d = int64(s)
			return nil
		}
	}
	return fmt.Errorf("%w: %T into %T", ErrUnsupportedScan, src, dest)
}
