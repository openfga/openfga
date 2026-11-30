package adapter

import (
	"context"

	"github.com/openfga/openfga/pkg/storage/adapter/ast"
)

// TupleRow represents a matched tuple returned when a Subproblem contains
// conditions or ends in a non-terminal rewrite node.
//
// ObjectID holds the identifier the engine needs to key the row to its next
// step: for a weight-one conditioned resolution it is the matched subject id
// ("*" for a wildcard), since the object is fixed per request; for a
// weight-two resolution it is the intermediate (tupleset) identifier.
//
// For a weight-two resolution the top-level TupleRow is the indirect
// (tupleset) tuple and Children holds the direct (target) tuples reached
// through it. The traversal engine applies the Subproblem's set operations
// over Children in-process; a passing child does not by itself make the Check
// true.
type TupleRow struct {
	ObjectID      string
	Relation      string
	ConditionName string
	ConditionCtx  []byte
	Children      []TupleRow
}

// Resolver executes Subproblem ASTs against storage:
//   - Unconditional terminal AST: returns (matched, nil, nil).
//   - Conditioned terminal AST:   returns (len(rows) > 0, rows, nil).
//   - Non-terminal frontier AST:  returns (len(rows) > 0, rows, nil) where
//     rows hold the discovered target ObjectIDs.
type Resolver interface {
	Resolve(
		ctx context.Context,
		storeID string,
		sub ast.Subproblem,
		subjectID string,
		objectIDs ...string,
	) (bool, []TupleRow, error)
}
