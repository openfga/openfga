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

	// RewriteConstTrue is an always-true leaf, used only as a RewriteExclusion
	// base that was decided unconditionally true upstream so the exclusion still
	// reduces to "true AND NOT <subtract>".
	RewriteConstTrue
)

// RewriteNode is a flat C-style tagged union representing a node in a
// rewrite AST. All child references are int32 indices into the owning
// Subproblem.Rewrite slice.
//
// Active fields by Kind:
//   - RewriteThis:           SubjectType, SubjectRelation, Condition
//   - RewriteComputed:       Relation, SubjectType, SubjectRelation, Condition
//   - RewriteUserset:        SubjectType, SubjectRelation, Condition, Children
//   - RewriteTupleToUserset: TuplesetRelation, SubjectType, SubjectRelation,
//     Condition, Children
//   - RewriteUnion:          Children (set union at current object level)
//   - RewriteIntersection:   Children (set intersection at current object level)
//   - RewriteExclusion:      Children (Children[0] \ Children[1])
//
// SubjectType names the target object type of the edge. The sentinel
// "<type>:*" denotes the public wildcard for that type (e.g. "user:*"), which
// the adapter matches against the literal _user value rather than composing it
// from a subject id. A bare type (e.g. "user") is a concrete subject.
type RewriteNode struct {
	Kind             RewriteKind
	Relation         string  // RewriteComputed: target relation on ObjectType
	TuplesetRelation string  // RewriteTupleToUserset: tupleset relation
	SubjectType      string  // Target object type; "<type>:*" is the public wildcard
	SubjectRelation  string  // Target relation on SubjectType (userset); "" for a concrete subject
	Condition        string  // Optional condition name ("" if unconditional)
	Children         []int32 // Indices into Subproblem.Rewrite
}

// Subproblem is a flat arena-allocated rewrite AST passed to the adapter.
//
// Invariants:
//   - Rewrite is non-empty, and Rewrite is always the root node.
//   - For RewriteUserset and RewriteTupleToUserset nodes, Children holds the
//     root index (typically len(Children) == 1) of the target expression
//     evaluated on (SubjectType, SubjectRelation), or is empty when
//     extracting a frontier without downstream target predicates.
type Subproblem struct {
	ObjectType     string
	ObjectRelation string
	Rewrite        []RewriteNode
}

// HasConditions reports whether any node in the Subproblem carries a
// condition, signaling that the adapter must return TupleRows for in-process
// evaluation.
func (s *Subproblem) HasConditions() bool {
	for i := range s.Rewrite {
		if s.Rewrite[i].Condition != "" {
			return true
		}
	}
	return false
}

// IsFrontier reports whether the Subproblem ends in a non-terminal rewrite
// node (Userset or TupleToUserset with no Children) for frontier extraction.
func (s *Subproblem) IsFrontier() bool {
	for i := range s.Rewrite {
		n := &s.Rewrite[i]
		isHop := n.Kind == RewriteUserset || n.Kind == RewriteTupleToUserset
		if isHop && len(n.Children) == 0 {
			return true
		}
	}
	return false
}
