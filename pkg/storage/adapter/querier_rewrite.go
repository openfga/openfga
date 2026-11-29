package adpater


// TupleRow represents a matched tuple returned when a Subproblem contains
// conditions or ends in a non-terminal rewrite node.
type TupleRow struct {
	ObjectID      string
	Relation      string
	ConditionName string
	ConditionCtx  []byte
}

// Resolver executes Subproblem ASTs against storage:
//   - Unconditional terminal AST: returns (matched, nil, nil).
//   - Conditioned terminal AST:   returns (len(rows) > 0, rows, nil).
//   - Non-terminal frontier AST:  returns (len(rows) > 0, rows, nil) where
//                                 rows hold the discovered target ObjectIDs.
type Resolver interface {
	Resolve(
		ctx context.Context,
		sub Subproblem,
		subjectID string,
		objectIDs ...string,
	) (bool, []TupleRow, error)
}
