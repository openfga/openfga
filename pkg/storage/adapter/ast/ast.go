package ast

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
