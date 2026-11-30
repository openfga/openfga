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

type Resolver interface {
	Resolve(
		ctx context.Context,
		storeID string,
		sub ast.Subproblem,
		subjectID string,
		objectIDs ...string,
	) (bool, []TupleRow, error)
}
