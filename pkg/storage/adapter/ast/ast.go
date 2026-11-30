package ast

import "github.com/openfga/openfga/pkg/storage/cache/keys"

var _ keys.Serializable = (*Subproblem)(nil)

type RewriteKind uint8

const (
	RewriteThis RewriteKind = iota
	RewriteComputed
	RewriteUnion
	RewriteIntersection
	RewriteExclusion
	RewriteUserset
	RewriteTupleToUserset
	RewriteConstTrue
)

type RewriteNode struct {
	Kind             RewriteKind
	Relation         string
	TuplesetRelation string
	SubjectType      string
	SubjectRelation  string
	Condition        string
	Children         []int32
}

type Subproblem struct {
	Rewrite        []RewriteNode
	ObjectType     string
	ObjectRelation string
	Weight         int
	HasConditions  bool
}

func (s *Subproblem) IsFrontier() bool {
	return s.HasConditions || s.Weight > 2
}

// Key returns a hash of s such that equal Subproblems have equal keys.
func (s *Subproblem) Key() string {
	b := keys.GetBuilder()
	defer b.Close()
	s.WriteTo(b.Builder)

	d := keys.GetDigest()
	defer d.Close()
	_, _ = d.Write(b.Bytes())
	b.Reset()
	b.EncodeUint64(d.Sum64())
	return b.Key().String()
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
		b.EncodeString(n.TuplesetRelation)
		b.EncodeString(n.SubjectType)
		b.EncodeString(n.SubjectRelation)
		b.EncodeString(n.Condition)
		b.EncodeArrayHeader(len(n.Children))
		for _, c := range n.Children {
			b.EncodeUint64(uint64(c))
		}
	}
}
