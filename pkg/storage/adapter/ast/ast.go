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
	Relation         string  // RewriteComputed: target relation on ObjectType
	TuplesetRelation string  // RewriteTupleToUserset: tupleset relation
	SubjectType      string  // Target object type; "<type>:*" is the public wildcard
	SubjectRelation  string  // Target relation on SubjectType (userset); "" for a concrete subject
	Condition        string  // Optional condition name ("" if unconditional)
	Children         []int32 // Indices into Subproblem.Rewrite
}

type Subproblem struct {
	ObjectType     string
	ObjectRelation string
	HasConditions  bool
	Weight 		   int
	Rewrite        []RewriteNode
}

func (s *Subproblem) Validate() error {
	
}

func (s *Subproblem) IsFrontier() bool {
	return s.HasConditions || s.Weight > 2
}
