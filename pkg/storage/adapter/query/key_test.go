package query

import (
	"database/sql/driver"
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	fga "github.com/openfga/openfga/pkg/storage/adapter/ast"
)

type namedString string

type namedBytes []byte

// valuerString binds as something other than its underlying string.
type valuerString string

func (v valuerString) Value() (driver.Value, error) { return "bound:" + string(v), nil }

func mustParseTime(t *testing.T, s string) time.Time {
	t.Helper()
	tm, err := time.Parse(time.RFC3339, s)
	require.NoError(t, err)
	return tm
}

// everyNode returns a statement that uses every node type, so mutating any field it reaches
// exercises every encoder case.
func everyNode() *Statement {
	limit, offset := uint64(10), uint64(5)
	col := func(alias string, c fga.Column) fga.ColNode { return fga.ColNode{Alias: alias, Name: c} }
	sub := &fga.Select{
		Columns: []fga.Projection{fga.LitNode{Value: int64(1)}},
		From:    []fga.Table{{Alias: "s"}},
		Where:   fga.CompareNode{Op: fga.OpEq, Left: col("s", fga.ColObjectID), Right: col("a", fga.ColObjectID)},
	}
	return &Statement{Select: fga.Select{
		Distinct: true,
		Columns: []fga.Projection{
			col("a", fga.ColObjectID),
			fga.AliasNode{Inner: fga.CastNode{Inner: col("a", fga.ColSubjectID), Type: fga.TypeVarchar}, Alias: "c"},
			fga.FuncNode{Fn: fga.FuncCoalesce, Args: []fga.ScalarValue{col("a", fga.ColCondition), fga.LitNode{Value: "none"}}},
			fga.JSONObjectNode{Pairs: []fga.JSONPairNode{{Key: fga.LitNode{Value: "k"}, Value: col("a", fga.ColObjectType)}}},
			fga.AggNode{Fn: fga.AggCount, Args: []fga.ScalarValue{col("a", fga.ColObjectID)}, Distinct: true, Filter: fga.ConstPredNode{Value: true}},
			fga.CaseSearchedNode{
				Branches: []fga.SearchedBranch{{When: fga.IsNullNode{Inner: col("a", fga.ColCondition)}, Then: fga.LitNode{Value: int64(1)}}},
				Else:     fga.LitNode{Value: int64(0)},
			},
			fga.CaseSimpleNode{
				Base:     col("a", fga.ColObjectRelation),
				Branches: []fga.SimpleBranch{{When: fga.LitNode{Value: "viewer"}, Then: fga.LitNode{Value: 1.5}}},
				Else:     fga.LitNode{Value: uint64(2)},
			},
			fga.SubqueryNode{Stmt: sub},
		},
		From: []fga.Table{{Alias: "a"}},
		Joins: []fga.JoinClause{{
			Type:  fga.JoinLeftOuter,
			Table: fga.Table{Alias: "b"},
			On:    fga.CompareNode{Op: fga.OpEq, Left: col("a", fga.ColSubjectID), Right: col("b", fga.ColObjectID)},
		}},
		Where: fga.LogicalNode{Op: fga.And, Parts: []fga.Predicate{
			fga.CompareNode{Op: fga.OpEq, Left: col("a", fga.ColStore), Right: fga.BindNode{Value: "store"}},
			fga.LikeNode{Left: col("a", fga.ColObjectID), Pattern: fga.BindNode{Value: "doc%"}},
			fga.BetweenNode{Inner: col("a", fga.ColObjectID), Lo: fga.BindNode{Value: int64(1)}, Hi: fga.BindNode{Value: 9}},
			fga.InNode{Left: col("a", fga.ColObjectRelation), Elems: []fga.ScalarValue{fga.BindNode{Value: namedString("viewer")}, fga.BindNode{Value: []byte("editor")}}},
			fga.QuantifiedNode{Left: col("a", fga.ColSubjectType), Op: fga.OpEq, Q: fga.Any, Set: fga.SetBindNode{Elems: []any{"user", nil}}},
			fga.NotNode{Inner: fga.ExistsNode{Stmt: sub}},
			fga.SubjectKindNode{Alias: "a", Kinds: fga.KindUser},
			fga.CompareNode{Op: fga.OpLt, Left: col("a", fga.ColObjectID), Right: fga.BindNode{Value: time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)}},
		}},
		GroupBy: []fga.ScalarValue{col("a", fga.ColObjectID)},
		Having:  fga.ConstPredNode{Value: true},
		OrderBy: []fga.OrderTerm{{Expr: col("a", fga.ColObjectID), Dir: fga.Descending}},
		Limit:   &limit,
		Offset:  &offset,
	}}
}

func mustKey(t *testing.T, s *Statement) string {
	t.Helper()
	k, err := s.Key()
	require.NoError(t, err)
	require.NotEmpty(t, k)
	return k
}

// variants returns copies of v that each differ from it in exactly one place: a changed leaf, a
// cleared pointer or interface, or a shortened slice.
func variants(t *testing.T, v reflect.Value) []reflect.Value {
	typ := v.Type()
	if typ == reflect.TypeFor[time.Time]() {
		return []reflect.Value{reflect.ValueOf(v.Interface().(time.Time).Add(time.Nanosecond))}
	}
	switch v.Kind() {
	case reflect.String:
		return []reflect.Value{reflect.ValueOf(v.String() + "x").Convert(typ)}
	case reflect.Bool:
		return []reflect.Value{reflect.ValueOf(!v.Bool()).Convert(typ)}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return []reflect.Value{reflect.ValueOf(v.Int() + 1).Convert(typ)}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return []reflect.Value{reflect.ValueOf(v.Uint() + 1).Convert(typ)}
	case reflect.Float32, reflect.Float64:
		return []reflect.Value{reflect.ValueOf(v.Float() + 1).Convert(typ)}
	case reflect.Slice:
		var out []reflect.Value
		if v.Len() > 0 {
			out = append(out, v.Slice(0, v.Len()-1))
		}
		for i := range v.Len() {
			for _, e := range variants(t, v.Index(i)) {
				c := reflect.MakeSlice(typ, v.Len(), v.Len())
				reflect.Copy(c, v)
				c.Index(i).Set(e)
				out = append(out, c)
			}
		}
		return out
	case reflect.Pointer:
		if v.IsNil() {
			return nil
		}
		out := []reflect.Value{reflect.Zero(typ)}
		for _, e := range variants(t, v.Elem()) {
			p := reflect.New(typ.Elem())
			p.Elem().Set(e)
			out = append(out, p)
		}
		return out
	case reflect.Interface:
		if v.IsNil() {
			return nil
		}
		out := []reflect.Value{reflect.Zero(typ)}
		for _, e := range variants(t, v.Elem()) {
			w := reflect.New(typ).Elem()
			w.Set(e)
			out = append(out, w)
		}
		return out
	case reflect.Struct:
		var out []reflect.Value
		for i := range v.NumField() {
			for _, f := range variants(t, v.Field(i)) {
				c := reflect.New(typ).Elem()
				c.Set(v)
				c.Field(i).Set(f)
				out = append(out, c)
			}
		}
		return out
	default:
		t.Fatalf("variants: unhandled kind %s (%s)", v.Kind(), typ)
		return nil
	}
}

// nodeTypes returns the visited node type names in v.
func nodeTypes(v reflect.Value, seen map[string]bool) {
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if !v.IsNil() {
			nodeTypes(v.Elem(), seen)
		}
	case reflect.Slice:
		for i := range v.Len() {
			nodeTypes(v.Index(i), seen)
		}
	case reflect.Struct:
		if v.Type().PkgPath() == reflect.TypeFor[fga.Select]().PkgPath() {
			seen[v.Type().Name()] = true
		}
		for i := range v.NumField() {
			nodeTypes(v.Field(i), seen)
		}
	}
}

// astNodeTypes parses package ast for the types that implement Node.
func astNodeTypes(t *testing.T) []string {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), "../ast/ast.go", nil, parser.SkipObjectResolution)
	require.NoError(t, err)
	var names []string
	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok || fn.Recv == nil || fn.Name.Name != "isNode" {
			continue
		}
		if id, ok := fn.Recv.List[0].Type.(*ast.Ident); ok {
			names = append(names, id.Name)
		}
	}
	require.NotEmpty(t, names)
	slices.Sort(names)
	return names
}

func TestKeyEveryNodeIsCovered(t *testing.T) {
	seen := map[string]bool{}
	nodeTypes(reflect.ValueOf(everyNode()), seen)
	for _, name := range astNodeTypes(t) {
		require.Truef(t, seen[name], "everyNode does not use ast.%s; add it so its fields are keyed", name)
	}
	mustKey(t, everyNode())
}

func TestKeyChangesWithEveryField(t *testing.T) {
	base := mustKey(t, everyNode())
	vs := variants(t, reflect.ValueOf(everyNode()).Elem())
	require.Greater(t, len(vs), 100)
	for _, v := range vs {
		s := v.Addr().Interface().(*Statement)
		k, err := s.Key()
		if err != nil {
			// Only removing a required subquery makes a statement unkeyable.
			require.ErrorIs(t, err, ErrUnkeyable)
			continue
		}
		require.NotEqualf(t, base, k, "key ignores a change: %#v", s.Select)
	}
}

func TestKeyIsStable(t *testing.T) {
	a, b := everyNode(), everyNode()
	require.Equal(t, mustKey(t, a), mustKey(t, b))
}

func TestKeyEquivalence(t *testing.T) {
	where := func(v any) *Statement {
		return &Statement{Select: fga.Select{
			Columns: []fga.Projection{fga.ColNode{Alias: "a", Name: fga.ColObjectID}},
			From:    []fga.Table{{Alias: "a"}},
			Where:   fga.CompareNode{Op: fga.OpEq, Left: fga.ColNode{Alias: "a", Name: fga.ColObjectID}, Right: fga.BindNode{Value: v}},
		}}
	}
	lit := func(v any) *Statement {
		s := where(nil)
		s.Select.Where = fga.CompareNode{Op: fga.OpEq, Left: fga.ColNode{Alias: "a", Name: fga.ColObjectID}, Right: fga.LitNode{Value: v}}
		return s
	}

	same := []struct {
		name string
		a, b *Statement
	}{
		{"int widths", where(int64(7)), where(int32(7))},
		{"int and int64", where(7), where(int64(7))},
		{"named string", where(namedString("x")), where("x")},
		{"named uint", where(fga.SubjectKinds(1)), where(uint8(1))},
		{"bound float widths", where(float32(0.1)), where(float64(float32(0.1)))},
		{"nil bytes of any type", where([]byte(nil)), where(namedBytes(nil))},
	}
	for _, tc := range same {
		t.Run("same/"+tc.name, func(t *testing.T) {
			require.Equal(t, mustKey(t, tc.a), mustKey(t, tc.b))
		})
	}

	utc := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	differ := []struct {
		name string
		a, b *Statement
	}{
		{"string and int", where("1"), where(int64(1))},
		{"string and bytes", where("x"), where([]byte("x"))},
		{"signed and unsigned", where(int64(1)), where(uint64(1))},
		{"int and float", where(int64(1)), where(1.0)},
		{"nil and empty string", where(nil), where("")},
		{"time zones", where(utc), where(utc.In(time.FixedZone("X", 0)))},
		{"negative zero", where(0.0), where(negZero())},
		{"bind and literal", where("x"), lit("x")},
		{"literal float widths", lit(float32(0.1)), lit(float64(float32(0.1)))},
		{"nil and empty bytes", where([]byte(nil)), where([]byte{})},
		{"named nil and empty bytes", where(namedBytes(nil)), where(namedBytes{})},
		{"nil bytes and NULL", where([]byte(nil)), where(nil)},
		{"zone offsets with the same name", where(mustParseTime(t, "2026-01-01T00:00:00+01:00")), where(mustParseTime(t, "2026-01-01T01:00:00+02:00"))},
	}
	for _, tc := range differ {
		t.Run("differ/"+tc.name, func(t *testing.T) {
			require.NotEqual(t, mustKey(t, tc.a), mustKey(t, tc.b))
		})
	}

	t.Run("differ/limit and offset", func(t *testing.T) {
		five := uint64(5)
		a, b := where("x"), where("x")
		a.Select.Limit, b.Select.Offset = &five, &five
		require.NotEqual(t, mustKey(t, a), mustKey(t, b))
	})

	t.Run("differ/slice boundaries", func(t *testing.T) {
		a := where("x")
		a.Select.Where = fga.InNode{Left: fga.LitNode{Value: "ab"}, Elems: []fga.ScalarValue{fga.LitNode{Value: "c"}}}
		b := where("x")
		b.Select.Where = fga.InNode{Left: fga.LitNode{Value: "a"}, Elems: []fga.ScalarValue{fga.LitNode{Value: "bc"}}}
		require.NotEqual(t, mustKey(t, a), mustKey(t, b))
	})
}

func negZero() float64 {
	z := 0.0
	return -z
}

func TestKeyUnkeyable(t *testing.T) {
	cases := map[string]*Statement{
		"bool value":          {Select: fga.Select{Where: fga.CompareNode{Left: fga.BindNode{Value: true}}}},
		"driver.Valuer value": {Select: fga.Select{Where: fga.CompareNode{Left: fga.BindNode{Value: valuerString("x")}}}},
		"struct value":        {Select: fga.Select{Where: fga.CompareNode{Left: fga.BindNode{Value: struct{}{}}}}},
		"non-byte slice":      {Select: fga.Select{Where: fga.CompareNode{Left: fga.BindNode{Value: []int{1}}}}},
		"set element":         {Select: fga.Select{Where: fga.QuantifiedNode{Set: fga.SetBindNode{Elems: []any{map[string]int{}}}}}},
		"pointer node":        {Select: fga.Select{Columns: []fga.Projection{&fga.ColNode{Alias: "a"}}}},
		"nil subquery":        {Select: fga.Select{Where: fga.ExistsNode{}}},
		"nested bad value":    {Select: fga.Select{Columns: []fga.Projection{fga.SubqueryNode{Stmt: &fga.Select{Where: fga.CompareNode{Left: fga.LitNode{Value: true}}}}}}},
	}
	for name, s := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := s.Key()
			require.ErrorIs(t, err, ErrUnkeyable)
		})
	}
}

func BenchmarkKey(b *testing.B) {
	s := everyNode()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := s.Key(); err != nil {
			b.Fatal(err)
		}
	}
}
