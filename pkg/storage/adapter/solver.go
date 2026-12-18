package adapter

import (
	"context"

	"github.com/openfga/openfga/pkg/storage/adapter/ast"
)

// TupleRow is a tuple returned by Solver.Solve.
type TupleRow struct {
	ObjectID      string
	Relation      string
	ConditionName string
	// ConditionCtx is the protobuf wire encoding of a google.protobuf.Struct.
	ConditionCtx []byte
	Children     []TupleRow
}

// Solver resolves a Subproblem against storage for one subject.
// If subp.IsFrontier() is false, the boolean is the result and the rows are
// nil. Otherwise, the rows are the matching tuples and the boolean is true
// if there are any. On error, the boolean and rows must be ignored.
type Solver interface {
	Solve(
		ctx context.Context,
		storeID string,
		subp ast.Subproblem,
		subjectID string,
		objectIDs ...string,
	) (bool, []TupleRow, error)
}
