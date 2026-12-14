package ast

import "github.com/openfga/openfga/pkg/storage/cache/keys"

var _ keys.Serializable = (*Subproblem)(nil)

// RewriteKind is the operation a RewriteNode performs.
//
// A "hop" is a node that moves evaluation to another type's relation: a
// userset (`[group#member]`) or a tuple-to-userset (`member from parent`).
type RewriteKind uint8

const (
	// RewriteThis is a direct assignment. With SubjectRelation set it is a
	// userset hop ([group#member]).
	RewriteThis RewriteKind = iota
	// RewriteComputed references Relation. With SubjectType and
	// SubjectRelation set it is a tuple-to-userset hop, and Relation is the
	// tupleset relation.
	RewriteComputed
	// RewriteUnion matches if any of Children matches.
	RewriteUnion
	// RewriteIntersection matches if all Children match.
	RewriteIntersection
	// RewriteExclusion matches if Children[0] matches and Children[1] does not.
	RewriteExclusion
)

// RewriteNode is one node of a Subproblem rewrite. A node does not record the
// object type it applies to; see Subproblem.Rewrite.
type RewriteNode struct {
	Kind RewriteKind
	// Relation is the relation referenced by RewriteComputed.
	Relation string
	// SubjectType is the assignable subject type, or the target type of a
	// hop. A public wildcard is written "<type>:*".
	SubjectType string
	// SubjectRelation is the target relation of a hop.
	SubjectRelation string
	// Condition is the name of the condition on a direct edge, if any.
	Condition string
	// Children are indices into Subproblem.Rewrite. For a hop they hold the
	// expression evaluated on the target; a hop without Children is a
	// frontier.
	Children []int32
}

// Subproblem is a portion of a relation's rewrite that a Solver resolves
// against storage in a single call.
type Subproblem struct {
	// Rewrite is an arena of nodes rooted at index 0. Nodes may be shared by
	// several parents. Each node is evaluated against one type#relation.
	// By default, that is ObjectType#ObjectRelation. Under the Children of a
	// hop, including through set operators, it is that hop's
	// SubjectType#SubjectRelation instead.
	Rewrite        []RewriteNode
	ObjectType     string
	ObjectRelation string
	// Weight is the relation's resolved weight from the weighted graph.
	Weight int
	// HasConditions is true if any node carries a Condition.
	HasConditions bool
}

// IsFrontier reports whether Solve returns rows for further evaluation.
func (s *Subproblem) IsFrontier() bool {
	return s.HasConditions || s.Weight > 2
}

// Key returns a hash of s such that equal Subproblems have equal keys.
func (s *Subproblem) Key() keys.Key {
	b := keys.GetBuilder()
	defer b.Close()
	s.WriteTo(b.Builder)

	d := keys.GetDigest()
	defer d.Close()
	_, _ = d.Write(b.Bytes())
	b.Reset()
	b.EncodeUint64(d.Sum64())
	return b.Key()
}

// WriteTo encodes every field of s into b, so other keys can include s without
// hashing it separately. It implements [keys.Serializable].
func (s *Subproblem) WriteTo(b *keys.Builder) {
	b.EncodeString(s.ObjectType)
	b.EncodeString(s.ObjectRelation)
	b.EncodeUint64(uint64(s.Weight))
	b.EncodeBool(s.HasConditions)
	b.EncodeArrayHeader(len(s.Rewrite))
	for _, n := range s.Rewrite {
		b.EncodeByte(byte(n.Kind))
		b.EncodeString(n.Relation)
		b.EncodeString(n.SubjectType)
		b.EncodeString(n.SubjectRelation)
		b.EncodeString(n.Condition)
		b.EncodeArrayHeader(len(n.Children))
		for _, c := range n.Children {
			b.EncodeUint64(uint64(c))
		}
	}
}
