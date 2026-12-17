package ast

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSubproblemIsFrontier(t *testing.T) {
	tests := []struct {
		name string
		subp Subproblem
		want bool
	}{
		{name: "weight_1_no_conditions", subp: Subproblem{Weight: 1}, want: false},
		{name: "weight_2_no_conditions", subp: Subproblem{Weight: 2}, want: false},
		{name: "weight_3_no_conditions", subp: Subproblem{Weight: 3}, want: true},
		{name: "weight_1_with_conditions", subp: Subproblem{Weight: 1, HasConditions: true}, want: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, tc.subp.IsFrontier())
		})
	}
}

// fullSubproblem sets every field and fills every slice, so a variant of any field is a change
// the key must see. Leaves have Children too, so it isn't a valid tree; the key doesn't check that.
func fullSubproblem() Subproblem {
	return Subproblem{
		ObjectType:     "document",
		ObjectRelation: "viewer",
		Weight:         2,
		HasConditions:  true,
		Rewrite: []RewriteNode{
			{
				Kind:            RewriteComputed,
				Relation:        "parent",
				SubjectType:     "group",
				SubjectRelation: "member",
				Condition:       "in_region",
				Children:        []int32{1, 2},
			},
			{Kind: RewriteThis, SubjectType: "user", Children: []int32{2}},
			{Kind: RewriteComputed, Relation: "owner", SubjectType: "user", Children: []int32{1}},
		},
	}
}

// variants returns copies of v that each differ from it in exactly one place: a changed leaf or a
// shortened slice.
func variants(t *testing.T, v reflect.Value) []reflect.Value {
	typ := v.Type()
	switch v.Kind() {
	case reflect.String:
		return []reflect.Value{reflect.ValueOf(v.String() + "x").Convert(typ)}
	case reflect.Bool:
		return []reflect.Value{reflect.ValueOf(!v.Bool()).Convert(typ)}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return []reflect.Value{reflect.ValueOf(v.Int() + 1).Convert(typ)}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return []reflect.Value{reflect.ValueOf(v.Uint() + 1).Convert(typ)}
	case reflect.Slice:
		if v.Len() == 0 {
			t.Fatalf("fullSubproblem leaves a %s empty; give it an element so changes to it are checked", typ)
		}
		out := []reflect.Value{v.Slice(0, v.Len()-1)}
		for i := range v.Len() {
			for _, e := range variants(t, v.Index(i)) {
				c := reflect.MakeSlice(typ, v.Len(), v.Len())
				reflect.Copy(c, v)
				c.Index(i).Set(e)
				out = append(out, c)
			}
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
		t.Fatalf("variants: unhandled kind %s (%s); encode it in WriteTo and handle it here", v.Kind(), typ)
		return nil
	}
}

func TestSubproblemKeyChangesWithEveryField(t *testing.T) {
	base := fullSubproblem()
	vs := variants(t, reflect.ValueOf(base))
	require.Greater(t, len(vs), 20)
	for _, v := range vs {
		s := v.Interface().(Subproblem)
		require.NotEqualf(t, base.Key(), s.Key(), "key ignores a change: %#v", s)
	}
}

func TestSubproblemKeyIsStable(t *testing.T) {
	a, b := fullSubproblem(), fullSubproblem()
	require.Equal(t, a.Key(), b.Key())
}

func TestSubproblemKeyFieldBoundaries(t *testing.T) {
	a := Subproblem{ObjectType: "ab", ObjectRelation: "c"}
	b := Subproblem{ObjectType: "a", ObjectRelation: "bc"}
	require.NotEqual(t, a.Key(), b.Key())
}
