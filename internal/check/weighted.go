package check

import (
	"context"
	"slices"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"
	"github.com/openfga/language/pkg/go/graph"

	"github.com/openfga/openfga/internal/modelgraph"
	"github.com/openfga/openfga/internal/telemetry"
	"github.com/openfga/openfga/pkg/storage"
	"github.com/openfga/openfga/pkg/storage/adapter"
	"github.com/openfga/openfga/pkg/storage/adapter/ast"
	"github.com/openfga/openfga/pkg/tuple"
)

var _ GroupStrategy = (*WeightedStrategy)(nil)

// WeightedStrategy resolves a group of weight-1 edges with a single datastore Solver call.
// It does not support contextual tuples.
type WeightedStrategy struct {
	model     *modelgraph.AuthorizationModelGraph
	datastore storage.RelationshipTupleReader
}

func NewWeighted(model *modelgraph.AuthorizationModelGraph, datastore storage.RelationshipTupleReader) *WeightedStrategy {
	return &WeightedStrategy{model: model, datastore: datastore}
}

// ExecuteOperator resolves the group by applying its Operator to its Edges.
func (s *WeightedStrategy) ExecuteOperator(ctx context.Context, req *Request, group *LogicalEdge) (resp *Response, err error) {
	ctx, span := tracer.Start(ctx, "weighted.ExecuteOperator", trace.WithAttributes(
		attribute.String("tuple_key", req.GetTupleString()),
		attribute.String("operation", group.Operator),
		attribute.Bool("allowed", false),
	))
	defer span.End()

	defer func() {
		if err != nil {
			telemetry.TraceError(span, err)
		} else if resp.GetAllowed() {
			span.SetAttributes(attribute.Bool("allowed", true))
		}
	}()

	subjType, subjID, subjRel := tuple.ToUserParts(req.GetTupleKey().GetUser())
	objectType, objectID := tuple.SplitObject(req.GetTupleKey().GetObject())

	// 1. Build the Subproblem.
	c := &weightedCheck{
		model:          s.model,
		req:            req,
		subjType:       subjType,
		subjID:         subjID,
		subjRel:        subjRel,
		subjTypeRel:    req.GetUserType(),
		subjIsWildcard: req.IsTypedWildcard(),
	}
	if _, err := c.addOperator(group.Edges, group.Operator); err != nil {
		return nil, err
	}
	if len(c.rewrite) == 0 {
		// No edge can reach the subject, so there is nothing to read.
		return &Response{Allowed: false}, nil
	}
	subp := ast.Subproblem{
		ObjectType:     objectType,
		ObjectRelation: req.GetTupleKey().GetRelation(),
		Rewrite:        c.rewrite,
		Weight:         1,
		HasConditions:  slices.ContainsFunc(c.rewrite, func(n ast.RewriteNode) bool { return n.Condition != graph.NoCond }),
	}

	// 2. Solve it.
	allowed, rows, err := s.datastore.Solver(req.GetConsistency()).Solve(ctx, req.GetStoreID(), subp, subjID, objectID)
	if err != nil {
		return nil, err
	}
	if !subp.HasConditions {
		// Without conditions, rows is nil and allowed is the answer.
		return &Response{Allowed: allowed}, nil
	}

	// 3. With conditions, Solver returns candidate rows and the conditions are evaluated here.
	allowed, err = c.evaluate(ctx, 0, rows)
	if err != nil {
		return nil, err
	}
	return &Response{Allowed: allowed}, nil
}

// noMatch is returned instead of a node index when the subject cannot match, meaning that subtree is
// false without reading anything. It leaves nothing behind in the rewrite.
const noMatch int32 = -1

// weightedCheck is the state for one ExecuteOperator call.
type weightedCheck struct {
	model *modelgraph.AuthorizationModelGraph
	req   *Request

	subjType string
	subjID   string
	subjRel  string
	// subjTypeRel is "type", or "type#relation" for a userset. Kept only to avoid building the string.
	subjTypeRel    string
	subjIsWildcard bool

	// rewrite becomes Subproblem.Rewrite, so the root is at index 0 and children are referred to by index.
	rewrite []ast.RewriteNode
}

// addOperator adds edges combined with operator to the rewrite and returns the index of the resulting
// node. It returns noMatch if the combination cannot be true for the subject.
func (c *weightedCheck) addOperator(edges []*graph.WeightedAuthorizationModelEdge, operator string) (int32, error) {
	switch operator {
	case graph.UnionOperator:
		idx := int32(len(c.rewrite))
		c.rewrite = append(c.rewrite, ast.RewriteNode{Kind: ast.RewriteUnion})

		var children []int32
		for _, edge := range edges {
			child, err := c.addEdge(edge)
			if err != nil {
				return noMatch, err
			}
			if child != noMatch { // a false branch adds nothing to a union
				children = append(children, child)
			}
		}

		switch len(children) {
		case 0:
			c.rewrite = c.rewrite[:idx] // no branch can reach the subject; remove the union itself
			return noMatch, nil
		case 1:
			c.collapse(idx)
		default:
			c.rewrite[idx].Children = children
		}
		return idx, nil

	case graph.IntersectionOperator:
		idx := int32(len(c.rewrite))
		c.rewrite = append(c.rewrite, ast.RewriteNode{Kind: ast.RewriteIntersection})

		children := make([]int32, 0, len(edges))
		for _, edge := range edges {
			child, err := c.addEdge(edge)
			if err != nil {
				return noMatch, err
			}
			if child == noMatch { // a false branch makes the whole intersection false
				c.rewrite = c.rewrite[:idx] // drop everything added for this subtree
				return noMatch, nil
			}
			children = append(children, child)
		}
		c.rewrite[idx].Children = children
		return idx, nil

	case graph.ExclusionOperator:
		if len(edges) != 2 {
			return noMatch, ErrPanicRequest
		}
		if c.subjIsWildcard {
			return noMatch, ErrWildcardInvalidRequest
		}
		baseEdge, subtractEdge := edges[0], edges[1]
		if c.subjRel != "" && c.pruned(subtractEdge) {
			// A userset subject cannot be checked against an exclusion it has no path through.
			return noMatch, ErrUsersetInvalidRequest
		}

		idx := int32(len(c.rewrite))
		c.rewrite = append(c.rewrite, ast.RewriteNode{Kind: ast.RewriteExclusion})

		base, err := c.addEdge(baseEdge)
		if err != nil || base == noMatch {
			c.rewrite = c.rewrite[:idx] // drop everything added for this subtree
			return noMatch, err
		}
		subtract, err := c.addEdge(subtractEdge)
		if err != nil {
			return noMatch, err
		}
		if subtract == noMatch { // nothing is subtracted, so this is just the base
			c.collapse(idx)
			return idx, nil
		}
		c.rewrite[idx].Children = []int32{base, subtract}
		return idx, nil

	default:
		return noMatch, ErrPanicRequest
	}
}

// addEdge adds a single edge to the rewrite and returns its index, or noMatch if the edge cannot reach
// the subject.
func (c *weightedCheck) addEdge(edge *graph.WeightedAuthorizationModelEdge) (int32, error) {
	if c.pruned(edge) {
		return noMatch, nil
	}

	switch edge.GetEdgeType() {
	case graph.DirectEdge:
		// In a weight-1 group, a direct edge always ends at a type, so it is a leaf.
		relation := tuple.GetRelation(edge.GetRelationDefinition())
		subjType, subjRel := c.subjType, c.subjRel
		if edge.GetTo().GetNodeType() == graph.SpecificTypeWildcard {
			subjType, subjRel = c.subjType+":"+tuple.Wildcard, ""
		}

		// Add a RewriteNode for each condition.
		leaves := make([]ast.RewriteNode, 0, len(edge.GetConditions()))
		for _, condition := range edge.GetConditions() { // graph.NoCond ("") means unconditioned
			leaf := ast.RewriteNode{SubjectType: subjType, SubjectRelation: subjRel, Condition: condition}
			if relation == c.req.GetTupleKey().GetRelation() {
				leaf.Kind = ast.RewriteThis // the relation being checked; Relation stays empty
			} else {
				leaf.Kind = ast.RewriteComputed
				leaf.Relation = relation
			}
			leaves = append(leaves, leaf)
		}

		if len(leaves) == 1 {
			c.rewrite = append(c.rewrite, leaves[0])
			return int32(len(c.rewrite) - 1), nil
		}
		idx := int32(len(c.rewrite))
		c.rewrite = append(c.rewrite, ast.RewriteNode{Kind: ast.RewriteUnion})
		for _, leaf := range leaves {
			c.rewrite = append(c.rewrite, leaf)
			c.rewrite[idx].Children = append(c.rewrite[idx].Children, int32(len(c.rewrite)-1))
		}
		return idx, nil

	case graph.ComputedEdge, graph.DirectLogicalEdge, graph.TTULogicalEdge, graph.RewriteEdge:
		// The edge leads to another node, which combines its own edges by its own operator
		// (union if it is not an operator node).
		node := edge.GetTo()
		nodeEdges, ok := c.model.GetEdgesFromNode(node)
		if !ok {
			return noMatch, ErrPanicRequest
		}
		operator := graph.UnionOperator
		if node.GetNodeType() == graph.OperatorNode {
			operator = node.GetLabel()
		}
		return c.addOperator(nodeEdges, operator)

	default:
		return noMatch, ErrPanicRequest
	}
}

// pruned reports whether the edge cannot reach the subject.
func (c *weightedCheck) pruned(edge *graph.WeightedAuthorizationModelEdge) bool {
	if _, ok := c.model.GetEdgeWeight(edge, c.subjTypeRel); !ok {
		return true
	}
	return c.subjIsWildcard && !slices.Contains(edge.GetWildcards(), c.subjTypeRel)
}

// collapse replaces the node at idx with its only child by removing idx and shifting the child's
// subtree down one place. The child is always the node right after idx: any siblings added before
// it were unreachable and have already been dropped, and any after it were never added.
func (c *weightedCheck) collapse(idx int32) {
	c.rewrite = slices.Delete(c.rewrite, int(idx), int(idx)+1)
	for i := int(idx); i < len(c.rewrite); i++ {
		for j := range c.rewrite[i].Children {
			c.rewrite[i].Children[j]--
		}
	}
}

// evaluate reports whether the rewrite node at idx holds, given the rows the Solver returned.
func (c *weightedCheck) evaluate(ctx context.Context, idx int32, rows []adapter.TupleRow) (bool, error) {
	n := &c.rewrite[idx]
	switch n.Kind {
	case ast.RewriteUnion:
		var firstErr error
		for _, child := range n.Children {
			ok, err := c.evaluate(ctx, child, rows)
			if ok {
				return true, nil
			}
			if err != nil && firstErr == nil {
				// Save err but continue in case another union branch returns true
				firstErr = err
			}
		}
		return false, firstErr

	case ast.RewriteIntersection:
		for _, child := range n.Children {
			if ok, err := c.evaluate(ctx, child, rows); err != nil || !ok {
				return false, err
			}
		}
		return true, nil

	case ast.RewriteExclusion:
		if ok, err := c.evaluate(ctx, n.Children[0], rows); err != nil || !ok {
			return false, err
		}
		subtracted, err := c.evaluate(ctx, n.Children[1], rows)
		return !subtracted && err == nil, err

	case ast.RewriteThis, ast.RewriteComputed:
		relation := n.Relation
		if n.Kind == ast.RewriteThis {
			relation = c.req.GetTupleKey().GetRelation()
		}
		wantID := c.subjID
		if n.SubjectType != c.subjType { // wildcard leaf, whose SubjectType is "<type>:*"
			wantID = tuple.Wildcard
		}

		// A tuple is unique per (object, relation, user), so at most one row can match.
		for i := range rows {
			row := &rows[i]
			if row.Relation != relation || row.ObjectID != wantID {
				continue
			}

			var conditionCtx *structpb.Struct
			if len(row.ConditionCtx) > 0 {
				conditionCtx = &structpb.Struct{}
				if err := proto.Unmarshal(row.ConditionCtx, conditionCtx); err != nil {
					return false, err
				}
			}
			user := tuple.BuildObject(c.subjType, row.ObjectID)
			if c.subjRel != "" {
				user = tuple.ToObjectRelationString(user, c.subjRel)
			}
			tk := &openfgav1.TupleKey{
				Object:    c.req.GetTupleKey().GetObject(),
				Relation:  row.Relation,
				User:      user,
				Condition: tuple.NewRelationshipCondition(row.ConditionName, conditionCtx),
			}
			return evaluateCondition(ctx, c.model, []string{n.Condition}, tk, c.req.GetContext())
		}
		return false, nil

	default:
		return false, ErrPanicRequest
	}
}
