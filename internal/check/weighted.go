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

type WeightedStrategy struct {
	datastore storage.RelationshipTupleReader
	model     *modelgraph.AuthorizationModelGraph
}

func NewWeighted(model *modelgraph.AuthorizationModelGraph, datastore storage.RelationshipTupleReader) *WeightedStrategy {
	return &WeightedStrategy{
		model:     model,
		datastore: datastore,
	}
}

// ExecuteOperator resolves a weight-1 group by applying the group's Operator to its Edges in a
// single solver round-trip.
func (s *WeightedStrategy) ExecuteOperator(ctx context.Context, req *Request, edge *LogicalEdge) (*Response, error) {
	switch edge.Operator {
	case graph.UnionOperator, graph.IntersectionOperator, graph.ExclusionOperator:
		return s.weight1(ctx, req, s.datastore.Solver(req.GetConsistency()), edge)
	default:
		return nil, ErrPanicRequest
	}
}

// branchState is a branch's value: decided without a read (branchTrue/branchFalse), or pending
// one (branchNeedsQuery).
type branchState uint8

const (
	branchNeedsQuery branchState = iota
	branchTrue
	branchFalse
)

// leaf is a weight-1 direct assignment. A wildcard leaf's edge targets `type:*`, so it matches
// only wildcard tuples.
type leaf struct {
	relation   string
	wildcard   bool
	conditions []string
}

// rwNode is the intermediate rewrite tree the first pass builds for leaves that need a read.
// Then flatten turns it into a Subproblem's arena-allocated []ast.RewriteNode (root at index 0).
type rwNode struct {
	kind     ast.RewriteKind
	relation string
	subjType string
	subjRel  string
	cond     string
	children []*rwNode
}

// branchResult is the outcome of evaluating a subtree. When state is branchNeedsQuery, node is the
// surviving rewrite subtree to resolve; it is nil otherwise.
type branchResult struct {
	state branchState
	node  *rwNode
}

// leafEvaluator lets the same subtree walk serve both passes: evaluateLeaf first, then a
// row-matching evaluator on the conditioned path.
type leafEvaluator func(ctx context.Context, l leaf) (branchResult, error)

// joinOp is the boolean profile of a set operator: the child state that decides the whole join, the
// identity returned when no child needs a read, and the rewrite kind of the wrapper node. Union and
// intersection are duals.
type joinOp struct {
	kind         ast.RewriteKind
	shortCircuit branchState
	identity     branchState
}

var (
	unionJoin        = joinOp{ast.RewriteUnion, branchTrue, branchFalse}
	intersectionJoin = joinOp{ast.RewriteIntersection, branchFalse, branchTrue}
)

// weight1 resolves a group of weight-1 edges in a single solver round-trip. When conditions are
// encountered, the candidate rows are gathered and conditions are evaluated in-app.
func (s *WeightedStrategy) weight1(ctx context.Context, req *Request, solver adapter.Solver, edge *LogicalEdge) (resp *Response, err error) {
	ctx, span := tracer.Start(ctx, "weighted.weight1", trace.WithAttributes(
		attribute.String("tuple_key", req.GetTupleString()),
		attribute.String("operation", edge.Operator),
		attribute.Bool("allowed", false),
	))
	defer span.End()

	defer func() {
		if err != nil {
			telemetry.TraceError(span, err)
			return
		}
		if resp.GetAllowed() {
			span.SetAttributes(attribute.Bool("allowed", true))
		}
	}()

	if solver == nil {
		return nil, ErrPanicRequest
	}

	w := &walker{
		model:          s.model,
		req:            req,
		subjNodeID:     req.GetUserType(),
		subjIsWildcard: req.IsTypedWildcard(),
	}

	w.hasCtxTuples = len(req.GetContextualTuples()) > 0

	w.subjType, w.subjID, w.subjRel = tuple.ToUserParts(req.GetTupleKey().GetUser())
	w.objectType, w.objectID = tuple.SplitObject(req.GetTupleKey().GetObject())

	// Branches decided without a read (e.g. by contextual tuples) are short-circuited, so only
	// leaves that need a read contribute to the rewrite tree.
	w.evalLeaf = w.evaluateLeaf
	res, err := w.evaluateSubtree(ctx, edge.Edges, edge.Operator)
	if err != nil {
		return nil, err
	}

	switch res.state {
	case branchTrue:
		span.SetAttributes(attribute.String("query_path", "no_query"), attribute.Bool("allowed", true))
		return &Response{Allowed: true}, nil
	case branchFalse:
		span.SetAttributes(attribute.String("query_path", "no_query"))
		return &Response{Allowed: false}, nil
	default: // branchNeedsQuery: a database read is required.
	}

	subp := ast.Subproblem{
		ObjectType:     w.objectType,
		ObjectRelation: req.GetTupleKey().GetRelation(),
		Rewrite:        flatten(res.node),
		// This strategy only resolves weight-1 groups; HasConditions tracks whether any surviving
		// leaf admitted a named condition (set during the first pass), selecting the adapter's
		// conditioned row-gathering path.
		Weight:        1,
		HasConditions: w.conditioned,
	}
	allowed, rows, err := solver.Solve(ctx, req.GetStoreID(), subp, w.subjID, w.objectID)
	if err != nil {
		return nil, err
	}

	// On the conditioned path allowed only reports that rows were returned; the verdict comes from
	// re-walking the subtree with in-app CEL evaluation over those rows.
	if !w.conditioned {
		span.SetAttributes(attribute.String("query_path", "unconditioned"))
		return &Response{Allowed: allowed}, nil
	}

	span.SetAttributes(attribute.String("query_path", "conditioned"))
	return w.evalConditioned(ctx, edge, rows)
}

// walker carries the per-request state shared by the subtree traversals.
type walker struct {
	model *modelgraph.AuthorizationModelGraph
	req   *Request

	subjIsWildcard bool

	objectType string
	objectID   string
	// subjNodeID is the subject's weighted-graph node ID: "type", or "type#rel" for usersets.
	subjNodeID string
	subjType   string
	subjID     string
	subjRel    string

	// evalLeaf decides a leaf for the pass in flight (evaluateLeaf first, a row-matching evaluator on
	// the conditioned re-walk); it is set once before each pass.
	evalLeaf leafEvaluator

	// conditioned is set when a surviving leaf admits a named condition, selecting that query path.
	conditioned  bool
	hasCtxTuples bool
}

func (w *walker) leafFrom(edge *graph.WeightedAuthorizationModelEdge) leaf {
	return leaf{
		relation:   tuple.GetRelation(edge.GetRelationDefinition()),
		wildcard:   edge.GetTo().GetNodeType() == graph.SpecificTypeWildcard,
		conditions: edge.GetConditions(),
	}
}

// leafNode builds the subtree a leaf contributes: one RewriteComputed per admitted condition
// (NoCond -> unconditional), unioned when there is more than one. A wildcard leaf targets the
// "<type>:*" subject.
func (w *walker) leafNode(l leaf) *rwNode {
	subjType := w.subjType
	subjRel := w.subjRel
	if l.wildcard {
		subjType = w.subjType + ":" + tuple.Wildcard
		subjRel = ""
	}

	mk := func(cond string) *rwNode {
		if cond != graph.NoCond {
			w.conditioned = true
		}
		return &rwNode{
			kind:     ast.RewriteComputed,
			relation: l.relation,
			subjType: subjType,
			subjRel:  subjRel,
			cond:     cond, // graph.NoCond ("") means unconditional
		}
	}

	if len(l.conditions) == 1 {
		return mk(l.conditions[0])
	}
	children := make([]*rwNode, 0, len(l.conditions))
	for _, c := range l.conditions {
		children = append(children, mk(c))
	}
	return &rwNode{kind: ast.RewriteUnion, children: children}
}

// flatten serializes the rewrite tree into a Subproblem arena via post-order DFS: children are
// appended before their parent, so a parent's child indices are known when its node is written and
// need no back-patching. Index 0 is reserved for the root (the adapter enters there); every other
// node lands after its children.
func flatten(root *rwNode) []ast.RewriteNode {
	out := make([]ast.RewriteNode, 1, 8) // index 0 is reserved for the root
	var visit func(n *rwNode) int32
	visit = func(n *rwNode) int32 {
		children := make([]int32, len(n.children))
		for i, c := range n.children {
			children[i] = visit(c)
		}
		node := ast.RewriteNode{
			Kind:            n.kind,
			Relation:        n.relation,
			SubjectType:     n.subjType,
			SubjectRelation: n.subjRel,
			Condition:       n.cond,
			Children:        children,
		}
		if n == root {
			out[0] = node
			return 0
		}
		idx := int32(len(out))
		out = append(out, node)
		return idx
	}
	visit(root)
	return out
}

// pruned reports whether an edge can't reach the request's subject, mirroring FlattenNode.
func (w *walker) pruned(edge *graph.WeightedAuthorizationModelEdge) bool {
	if _, ok := w.model.GetEdgeWeight(edge, w.subjNodeID); !ok {
		return true
	}
	if w.subjIsWildcard && !slices.Contains(edge.GetWildcards(), w.subjNodeID) {
		return true
	}
	return false
}

// evaluateSubtree combines edges under operation with short-circuiting, delegating leaves to
// w.evalLeaf. On the first pass the surviving leaves are assembled into a rewrite tree; on the
// conditioned re-walk every leaf is decided, so no tree is built.
func (w *walker) evaluateSubtree(ctx context.Context, edges []*graph.WeightedAuthorizationModelEdge, operation string) (branchResult, error) {
	switch operation {
	case graph.UnionOperator:
		return w.evaluateJoin(ctx, edges, unionJoin)
	case graph.IntersectionOperator:
		return w.evaluateJoin(ctx, edges, intersectionJoin)
	case graph.ExclusionOperator:
		if w.subjIsWildcard {
			return branchResult{}, ErrWildcardInvalidRequest
		}
		if len(edges) != 2 {
			return branchResult{}, ErrPanicRequest
		}
		if w.subjRel != "" {
			if _, ok := w.model.GetEdgeWeight(edges[1], w.subjNodeID); !ok {
				return branchResult{}, ErrUsersetInvalidRequest
			}
		}
		base, err := w.evaluateEdge(ctx, edges[0])
		if err != nil {
			return branchResult{}, err
		}
		if base.state == branchFalse {
			return branchResult{state: branchFalse}, nil
		}
		subtract, err := w.evaluateEdge(ctx, edges[1])
		if err != nil {
			return branchResult{}, err
		}
		if subtract.state == branchTrue {
			return branchResult{state: branchFalse}, nil
		}
		if subtract.state == branchFalse {
			return base, nil
		}
		// subtract needs a read. Keep the base (a const-true leaf when the base was decided
		// unconditionally true upstream) so the exclusion stays `base AND NOT subtract`.
		baseNode := base.node
		if base.state == branchTrue {
			baseNode = &rwNode{kind: ast.RewriteConstTrue}
		}
		return branchResult{
			state: branchNeedsQuery,
			node:  &rwNode{kind: ast.RewriteExclusion, children: []*rwNode{baseNode, subtract.node}},
		}, nil
	default:
		return branchResult{}, ErrPanicRequest
	}
}

// evaluateJoin folds a union or intersection (duals parameterized by shortCircuit/identity): a child
// in the shortCircuit state decides the whole join, a child needing a read is kept, and a child in
// the identity state contributes nothing. With no kept children the join collapses to its identity;
// with one it needs no wrapper; with more it becomes a kind node.
func (w *walker) evaluateJoin(ctx context.Context, edges []*graph.WeightedAuthorizationModelEdge, op joinOp) (branchResult, error) {
	var children []*rwNode
	for _, edge := range edges {
		r, err := w.evaluateEdge(ctx, edge)
		if err != nil {
			return branchResult{}, err
		}
		switch r.state {
		case op.shortCircuit:
			return branchResult{state: op.shortCircuit}, nil
		case branchNeedsQuery:
			children = append(children, r.node)
		}
	}
	switch len(children) {
	case 0:
		return branchResult{state: op.identity}, nil
	case 1:
		return branchResult{state: branchNeedsQuery, node: children[0]}, nil
	default:
		return branchResult{state: branchNeedsQuery, node: &rwNode{kind: op.kind, children: children}}, nil
	}
}

func (w *walker) evaluateEdge(ctx context.Context, edge *graph.WeightedAuthorizationModelEdge) (branchResult, error) {
	if w.pruned(edge) {
		return branchResult{state: branchFalse}, nil
	}
	switch edge.GetEdgeType() {
	case graph.DirectEdge:
		// A direct edge always terminates at a type node, which is a weight-1 leaf.
		return w.evalLeaf(ctx, w.leafFrom(edge))
	case graph.ComputedEdge, graph.DirectLogicalEdge, graph.TTULogicalEdge, graph.RewriteEdge:
		return w.evaluateNode(ctx, edge.GetTo())
	default:
		return branchResult{}, ErrPanicRequest
	}
}

// evaluateNode combines a node's edges by its operator, or by union for a non-operator node.
func (w *walker) evaluateNode(ctx context.Context, node *graph.WeightedAuthorizationModelNode) (branchResult, error) {
	edges, ok := w.model.GetEdgesFromNode(node)
	if !ok {
		return branchResult{}, ErrPanicRequest
	}
	operation := graph.UnionOperator
	if node.GetNodeType() == graph.OperatorNode {
		operation = node.GetLabel()
	}
	return w.evaluateSubtree(ctx, edges, operation)
}

// evaluateLeaf is the first-pass evaluator. A matching contextual tuple overrides stored tuples; a
// miss yields branchNeedsQuery with the leaf's rewrite subtree, since the tuple may be stored.
func (w *walker) evaluateLeaf(ctx context.Context, l leaf) (branchResult, error) {
	satisfied, matched, err := w.contextLeafSatisfied(ctx, l)
	if err != nil {
		return branchResult{}, err
	}
	if matched {
		if satisfied {
			return branchResult{state: branchTrue}, nil
		}
		return branchResult{state: branchFalse}, nil
	}
	return branchResult{state: branchNeedsQuery, node: w.leafNode(l)}, nil
}

// contextLeafSatisfied reports whether a contextual tuple matches the leaf and, if so, whether it
// passes the leaf's condition. Unconditioned leaves need no special case: NoCond ("") matches an
// unconditioned tuple's empty condition name in evaluateCondition.
func (w *walker) contextLeafSatisfied(ctx context.Context, l leaf) (satisfied, matched bool, err error) {
	if !w.hasCtxTuples {
		return false, false, nil
	}
	var cts []*openfgav1.TupleKey
	var ok bool
	if l.wildcard {
		cts, ok = w.req.GetContextualTuplesByObjectID(w.req.GetTupleKey().GetObject(), l.relation, w.subjNodeID)
	} else {
		cts, ok = w.req.GetContextualTuplesByUserID(w.req.GetTupleKey().GetUser(), l.relation, w.objectType)
	}
	if !ok {
		return false, false, nil
	}
	for _, ct := range cts {
		if l.wildcard {
			if !tuple.IsTypedWildcard(ct.GetUser()) {
				continue
			}
		} else if ct.GetObject() != w.req.GetTupleKey().GetObject() {
			continue
		}
		satisfied, err := evaluateCondition(ctx, w.model, l.conditions, ct, w.req.GetContext())
		if err != nil {
			return false, false, err
		}
		return satisfied, true, nil
	}
	return false, false, nil
}

// evalConditioned re-walks the subtree against the returned rows, evaluating conditions in-app.
func (w *walker) evalConditioned(ctx context.Context, edge *LogicalEdge, rows []adapter.TupleRow) (*Response, error) {
	w.evalLeaf = func(ctx context.Context, l leaf) (branchResult, error) {
		ok, err := w.conditionedLeafSatisfied(ctx, l, rows)
		if err != nil {
			return branchResult{}, err
		}
		if ok {
			return branchResult{state: branchTrue}, nil
		}
		return branchResult{state: branchFalse}, nil
	}
	res, err := w.evaluateSubtree(ctx, edge.Edges, edge.Operator)
	if err != nil {
		return nil, err
	}
	return &Response{Allowed: res.state == branchTrue}, nil
}

// conditionedLeafSatisfied reports whether a contextual tuple or a returned row satisfies the leaf.
// Tuples are unique per (object, relation, user), so the first matching row decides it.
func (w *walker) conditionedLeafSatisfied(ctx context.Context, l leaf, rows []adapter.TupleRow) (bool, error) {
	if satisfied, matched, err := w.contextLeafSatisfied(ctx, l); err != nil || matched {
		return satisfied, err
	}
	for i := range rows {
		r := &rows[i]
		if r.Relation != l.relation {
			continue
		}
		if l.wildcard {
			if r.ObjectID != tuple.Wildcard {
				continue
			}
		} else if r.ObjectID != w.subjID {
			continue
		}
		return w.evaluateRow(ctx, r, l)
	}
	return false, nil
}

// evaluateRow decodes the row's condition context lazily, only for rows a leaf reaches. ObjectID is
// the matched subject id.
func (w *walker) evaluateRow(ctx context.Context, row *adapter.TupleRow, l leaf) (bool, error) {
	var condCtx *structpb.Struct
	if len(row.ConditionCtx) > 0 {
		condCtx = &structpb.Struct{}
		if err := proto.Unmarshal(row.ConditionCtx, condCtx); err != nil {
			return false, err
		}
	}
	user := tuple.BuildObject(w.subjType, row.ObjectID)
	if w.subjRel != "" {
		user = tuple.ToObjectRelationString(user, w.subjRel)
	}
	tk := &openfgav1.TupleKey{
		Object:    w.req.GetTupleKey().GetObject(),
		Relation:  row.Relation,
		User:      user,
		Condition: tuple.NewRelationshipCondition(row.ConditionName, condCtx),
	}
	return evaluateCondition(ctx, w.model, l.conditions, tk, w.req.GetContext())
}
