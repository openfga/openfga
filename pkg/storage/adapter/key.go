package adapter

import (
	"github.com/openfga/openfga/pkg/storage/adapter/ast"
	"github.com/openfga/openfga/pkg/storage/cache/keys"
)

// ResolveKey returns a hash of the [Resolver.Resolve] arguments such that
// calls with equal keys return the same result.
func ResolveKey(storeID string, subp ast.Subproblem, subjectID string, objectIDs ...string) string {
	b := keys.GetBuilder()
	defer b.Close()

	b.EncodeString(storeID)
	b.EncodeString(subp.ObjectType)
	b.EncodeString(subp.ObjectRelation)
	b.EncodeUint64(uint64(subp.Weight))
	b.EncodeBool(subp.HasConditions)
	b.EncodeArrayHeader(len(subp.Rewrite))
	for _, n := range subp.Rewrite {
		b.EncodeByte(byte(n.Kind))
		b.EncodeString(n.Relation)
		b.EncodeString(n.TuplesetRelation)
		b.EncodeString(n.SubjectType)
		b.EncodeString(n.SubjectRelation)
		b.EncodeString(n.Condition)
		b.EncodeArrayHeader(len(n.Children))
		for _, c := range n.Children {
			b.EncodeUint64(uint64(c))
		}
	}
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
