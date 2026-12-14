package adapter

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openfga/openfga/pkg/storage/adapter/ast"
	"github.com/openfga/openfga/pkg/storage/cache/keys"
)

// Subproblem field coverage is owned by ast.Subproblem's tests; these cover SolveKey's own args.

var keySub = ast.Subproblem{ObjectType: "document", ObjectRelation: "viewer"}

func TestSolveKeyChangesWithEveryArg(t *testing.T) {
	base := SolveKey("store", keySub, "anne", "1", "2")
	otherSub := keySub
	otherSub.ObjectRelation = "editor"
	cases := map[string]keys.Key{
		"store":      SolveKey("other", keySub, "anne", "1", "2"),
		"subproblem": SolveKey("store", otherSub, "anne", "1", "2"),
		"subject":    SolveKey("store", keySub, "bob", "1", "2"),
		"object ID":  SolveKey("store", keySub, "anne", "1", "3"),
		"fewer IDs":  SolveKey("store", keySub, "anne", "1"),
	}
	for name, key := range cases {
		t.Run(name, func(t *testing.T) {
			require.NotEqual(t, base, key)
		})
	}
}

func TestSolveKeyIsStable(t *testing.T) {
	a := SolveKey("store", keySub, "anne", "1", "2")
	b := SolveKey("store", keySub, "anne", "1", "2")
	require.Equal(t, a, b)
}

func TestSolveKeyFieldBoundaries(t *testing.T) {
	cases := map[string][2]keys.Key{
		"store and subject": {
			SolveKey("ab", keySub, "c", "1"),
			SolveKey("a", keySub, "bc", "1"),
		},
		"subject and objects": {
			SolveKey("s", keySub, "a", "b"),
			SolveKey("s", keySub, "", "a", "b"),
		},
		"split object ID": {
			SolveKey("s", keySub, "a", "bc"),
			SolveKey("s", keySub, "a", "b", "c"),
		},
		"no object IDs vs one empty": {
			SolveKey("s", keySub, "a"),
			SolveKey("s", keySub, "a", ""),
		},
	}
	for name, pair := range cases {
		t.Run(name, func(t *testing.T) {
			require.NotEqual(t, pair[0], pair[1])
		})
	}
}
