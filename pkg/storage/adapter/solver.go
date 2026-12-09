package adapter

import (
	"context"

	"github.com/openfga/openfga/pkg/storage/adapter/ast"
)

type TupleRow struct {
	ObjectID      string
	Relation      string
	ConditionName string
	ConditionCtx  []byte
	Children      []TupleRow
}

type Solver interface {
	Solve(
		ctx context.Context,
		storeID string,
		subp ast.Subproblem,
		subjectID string,
		objectIDs ...string,
	) (bool, []TupleRow, error)
}
