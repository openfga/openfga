package adapter

import (
	"github.com/openfga/openfga/pkg/storage/adapter/ast"
	"github.com/openfga/openfga/pkg/storage/cache/keys"
)

// SolveKey returns a hash of the [Solver.Solve] arguments such that calls with
// equal keys return the same result.
func SolveKey(storeID string, subp ast.Subproblem, subjectID string, objectIDs ...string) string {
	b := keys.GetBuilder()
	defer b.Close()

	b.EncodeString(storeID)
	b.Serialize(&subp)
	b.EncodeString(subjectID)
	b.EncodeArrayHeader(len(objectIDs))
	for _, id := range objectIDs {
		b.EncodeString(id)
	}

	d := keys.GetDigest()
	defer d.Close()
	_, _ = d.Write(b.Bytes())
	b.Reset()
	b.EncodeUint64(d.Sum64())
	return b.Key().String()
}
