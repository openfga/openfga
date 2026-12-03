package adapter

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openfga/openfga/pkg/storage/adapter/ast"
)

type keyArgs struct {
	StoreID   string
	Sub       ast.Subproblem
	SubjectID string
	ObjectIDs []string
}

func (a keyArgs) key() string {
	return ResolveKey(a.StoreID, a.Sub, a.SubjectID, a.ObjectIDs...)
}

// fullArgs sets every field and fills every slice, so a variant of any field is a change the
// key must see. Leaves have Children too, so it isn't a valid tree; the key doesn't check that.
func fullArgs() keyArgs {
	return keyArgs{
		StoreID: "store",
		Sub: ast.Subproblem{
			ObjectType:     "document",
			ObjectRelation: "viewer",
			Weight:         2,
			HasConditions:  true,
			Rewrite: []ast.RewriteNode{
				{
					Kind:             ast.RewriteTupleToUserset,
					Relation:         "member",
					TuplesetRelation: "parent",
					SubjectType:      "group",
					SubjectRelation:  "member",
					Condition:        "in_region",
					Children:         []int32{1, 2},
				},
				{Kind: ast.RewriteThis, SubjectType: "user", Children: []int32{2}},
				{Kind: ast.RewriteComputed, Relation: "owner", SubjectType: "user", Children: []int32{1}},
			},
		},
		SubjectID: "anne",
		ObjectIDs: []string{"1", "2"},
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
			t.Fatalf("fullArgs leaves a %s empty; give it an element so changes to it are checked", typ)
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
		t.Fatalf("variants: unhandled kind %s (%s); key it in ResolveKey and handle it here", v.Kind(), typ)
		return nil
	}
}

func TestResolveKeyChangesWithEveryField(t *testing.T) {
	base := fullArgs().key()
	vs := variants(t, reflect.ValueOf(fullArgs()))
	require.Greater(t, len(vs), 20)
	for _, v := range vs {
		a := v.Interface().(keyArgs)
		require.NotEqualf(t, base, a.key(), "key ignores a change: %#v", a)
	}
}

func TestResolveKeyIsStable(t *testing.T) {
	a, b := fullArgs(), fullArgs()
	require.Equal(t, a.key(), b.key())
}

func TestResolveKeyFieldBoundaries(t *testing.T) {
	sub := ast.Subproblem{ObjectType: "document"}
	cases := map[string][2]string{
		"store and subject": {
			ResolveKey("ab", sub, "c", "1"),
			ResolveKey("a", sub, "bc", "1"),
		},
		"subject and objects": {
			ResolveKey("s", sub, "a", "b"),
			ResolveKey("s", sub, "", "a", "b"),
		},
		"split object ID": {
			ResolveKey("s", sub, "a", "bc"),
			ResolveKey("s", sub, "a", "b", "c"),
		},
		"no object IDs vs one empty": {
			ResolveKey("s", sub, "a"),
			ResolveKey("s", sub, "a", ""),
		},
	}
	for name, keys := range cases {
		t.Run(name, func(t *testing.T) {
			require.NotEqual(t, keys[0], keys[1])
		})
	}
}
