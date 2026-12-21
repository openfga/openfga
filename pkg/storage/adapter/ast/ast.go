package ast

// RewriteKind is the operation a RewriteNode performs.
type RewriteKind uint8

const (
	// RewriteThis is a direct assignment, or, with SubjectRelation set, it is a userset.
	RewriteThis RewriteKind = iota
	// RewriteComputed references Relation. With SubjectType and SubjectRelation
	// set, it is a TTU, and Relation is the tupleset relation.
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
	// userset/TTU. A public wildcard is written "<type>:*".
	SubjectType string
	// SubjectRelation is the relation of a userset ("member" in [group#member]).
	// For TTUs, it is the relation before "from" ("viewer" in "viewer from parent").
	SubjectRelation string
	// Condition is the name of the condition on a direct edge, if any.
	Condition string
	// Children are indices into Subproblem.Rewrite. For a userset/TTU, they
	// hold the expression evaluated on the target; a userset/TTU without
	// Children is a weight 3+ frontier.
	Children []int32
}

// Subproblem is a portion of a relation's rewrite that a Solver resolves
// against storage in a single call.
//
// Only weight-1 relations are combined into one subproblem. Weight 2+
// userset/TTUs are resolved individually, each as its own subproblem.
type Subproblem struct {
	// Rewrite is an arena of nodes rooted at index 0. Nodes may be shared by
	// several parents. Each node is evaluated against one type#relation.
	// By default, that is ObjectType#ObjectRelation. Under the Children of a
	// userset/TTU, including through set operators, it is that userset/TTU's
	// SubjectType#SubjectRelation instead.
	Rewrite        []RewriteNode
	ObjectType     string
	ObjectRelation string
	// Weight is the subproblem's resolved weight from the weighted graph.
	Weight int
	// HasConditions is true if any node carries a Condition.
	HasConditions bool
}

// IsFrontier reports whether Solve returns rows for further evaluation.
func (s *Subproblem) IsFrontier() bool {
	return s.HasConditions || s.Weight > 2
}
