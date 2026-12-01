package check

import (
	"context"
	"slices"
	"strconv"
	"strings"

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

var _ GroupStrategy = (*SQLStrategy)(nil)

type SQLStrategy struct {
	datastore storage.RelationshipTupleReader
	model     *modelgraph.AuthorizationModelGraph
}

func NewSQL(model *modelgraph.AuthorizationModelGraph, datastore storage.RelationshipTupleReader) *SQLStrategy {
	return &SQLStrategy{
		model:     model,
		datastore: datastore,
	}
}

func (s *SQLStrategy) Union(ctx context.Context, req *Request, edge *LogicalEdge) (*Response, error) {
	return s.weight1(ctx, req, s.datastore.Resolver(req.GetConsistency()), edge.Edges, graph.UnionOperator)
}

func (s *SQLStrategy) Intersection(ctx context.Context, req *Request, edge *LogicalEdge) (*Response, error) {
	return s.weight1(ctx, req, s.datastore.Resolver(req.GetConsistency()), edge.Edges, graph.IntersectionOperator)
}

func (s *SQLStrategy) Exclusion(ctx context.Context, req *Request, edge *LogicalEdge) (*Response, error) {
	return s.weight1(ctx, req, s.datastore.Resolver(req.GetConsistency()), edge.Edges, graph.ExclusionOperator)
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
// flatten turns it into a Subproblem's arena-allocated []ast.RewriteNode (root at index 0).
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

// weight1 resolves a group of weight-1 edges in a single resolver round-trip. When conditions are
// encountered, the candidate rows are gathered and conditions are evaluated in-app.
func (s *SQLStrategy) weight1(ctx context.Context, req *Request, resolver adapter.Resolver, edges []*graph.WeightedAuthorizationModelEdge, operation string) (resp *Response, err error) {
	ctx, span := tracer.Start(ctx, "sql.weight1", trace.WithAttributes(
		attribute.String("tuple_key", req.GetTupleString()),
		attribute.String("operation", operation),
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

	if resolver == nil {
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
	res, err := w.evaluateSubtree(ctx, edges, operation, w.evaluateLeaf)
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

	sub := ast.Subproblem{
		ObjectType:     w.objectType,
		ObjectRelation: req.GetTupleKey().GetRelation(),
		Rewrite:        flatten(res.node),
		// This strategy only resolves weight-1 groups; HasConditions tracks whether any surviving
		// leaf admitted a named condition (set during the first pass), selecting the adapter's
		// conditioned row-gathering path.
		Weight:        1,
		HasConditions: w.conditioned,
	}
	allowed, rows, err := resolver.Resolve(ctx, req.GetStoreID(), sub, w.subjID, w.objectID)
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
	return w.evalConditioned(ctx, edges, operation, rows)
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

// flatten serializes the rewrite tree into a Subproblem arena, interning structurally identical
// nodes to one slot (so the arena is a DAG: a leaf reached by two paths is stored once). The root
// is at index 0 and every child's index is greater than its parent's.
func flatten(root *rwNode) []ast.RewriteNode {
	// Children must be interned before their parent's key can be computed, so this builds
	// bottom-up: nodes are appended in post-order (children before parents, root last). The final
	// reversal below flips that into the root-at-0, parents-before-children ordering.
	var out []ast.RewriteNode
	memo := make(map[string]int32)
	var visit func(n *rwNode) int32
	visit = func(n *rwNode) int32 {
		children := make([]int32, len(n.children))
		for i, c := range n.children {
			children[i] = visit(c)
		}
		key := rewriteKey(n, children)
		if idx, ok := memo[key]; ok {
			return idx
		}
		idx := int32(len(out))
		out = append(out, ast.RewriteNode{
			Kind:            n.kind,
			Relation:        n.relation,
			SubjectType:     n.subjType,
			SubjectRelation: n.subjRel,
			Condition:       n.cond,
			Children:        children,
		})
		memo[key] = idx
		return idx
	}
	visit(root)

	// The root is appended last (it strictly contains every descendant, so it never interns). Map
	// post-order index i to len-1-i: the root lands at 0 and, because a child always precedes its
	// parents in post-order, every child's new index exceeds its parents'.
	last := int32(len(out)) - 1
	reversed := make([]ast.RewriteNode, len(out))
	for i := range out {
		node := out[i]
		remapped := make([]int32, len(node.Children))
		for j, c := range node.Children {
			remapped[j] = last - c
		}
		node.Children = remapped
		reversed[last-int32(i)] = node
	}
	return reversed
}

// rewriteKey is the interning identity of a node: its fields plus its already-interned child
// indices. Two nodes share a slot only when this key matches.
func rewriteKey(n *rwNode, children []int32) string {
	var b strings.Builder
	b.WriteByte(byte(n.kind))
	for _, s := range [...]string{n.relation, n.subjType, n.subjRel, n.cond} {
		b.WriteByte(0)
		b.WriteString(s)
	}
	for _, c := range children {
		b.WriteByte(0)
		b.WriteString(strconv.Itoa(int(c)))
	}
	return b.String()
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
// evalLeaf. On the first pass the surviving leaves are assembled into a rewrite tree; on the
// conditioned re-walk every leaf is decided, so no tree is built.
func (w *walker) evaluateSubtree(ctx context.Context, edges []*graph.WeightedAuthorizationModelEdge, operation string, evalLeaf leafEvaluator) (branchResult, error) {
	switch operation {
	case graph.UnionOperator:
		var children []*rwNode
		for _, edge := range edges {
			r, err := w.evaluateEdge(ctx, edge, evalLeaf)
			if err != nil {
				return branchResult{}, err
			}
			switch r.state {
			case branchTrue:
				return branchResult{state: branchTrue}, nil
			case branchNeedsQuery:
				children = append(children, r.node)
			default: // branchFalse contributes nothing to a union.
			}
		}
		return combine(ast.RewriteUnion, children, branchFalse), nil
	case graph.IntersectionOperator:
		var children []*rwNode
		for _, edge := range edges {
			r, err := w.evaluateEdge(ctx, edge, evalLeaf)
			if err != nil {
				return branchResult{}, err
			}
			switch r.state {
			case branchFalse:
				return branchResult{state: branchFalse}, nil
			case branchNeedsQuery:
				children = append(children, r.node)
			default: // branchTrue contributes nothing to an intersection.
			}
		}
		return combine(ast.RewriteIntersection, children, branchTrue), nil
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
		base, err := w.evaluateEdge(ctx, edges[0], evalLeaf)
		if err != nil {
			return branchResult{}, err
		}
		if base.state == branchFalse {
			return branchResult{state: branchFalse}, nil
		}
		subtract, err := w.evaluateEdge(ctx, edges[1], evalLeaf)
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

// combine folds a set operator's surviving children: none yields the identity state, one is
// returned directly (no redundant wrapper), more are wrapped in a kind node.
func combine(kind ast.RewriteKind, children []*rwNode, identity branchState) branchResult {
	switch len(children) {
	case 0:
		return branchResult{state: identity}
	case 1:
		return branchResult{state: branchNeedsQuery, node: children[0]}
	default:
		return branchResult{state: branchNeedsQuery, node: &rwNode{kind: kind, children: children}}
	}
}

func (w *walker) evaluateEdge(ctx context.Context, edge *graph.WeightedAuthorizationModelEdge, evalLeaf leafEvaluator) (branchResult, error) {
	if w.pruned(edge) {
		return branchResult{state: branchFalse}, nil
	}
	switch edge.GetEdgeType() {
	case graph.DirectEdge:
		// A direct edge always terminates at a type node, which is a weight-1 leaf.
		return evalLeaf(ctx, w.leafFrom(edge))
	case graph.ComputedEdge, graph.DirectLogicalEdge, graph.TTULogicalEdge, graph.RewriteEdge:
		return w.evaluateNode(ctx, edge.GetTo(), evalLeaf)
	default:
		return branchResult{}, ErrPanicRequest
	}
}

// evaluateNode combines a node's edges by its operator, or by union for a non-operator node.
func (w *walker) evaluateNode(ctx context.Context, node *graph.WeightedAuthorizationModelNode, evalLeaf leafEvaluator) (branchResult, error) {
	edges, ok := w.model.GetEdgesFromNode(node)
	if !ok {
		return branchResult{}, ErrPanicRequest
	}
	operation := graph.UnionOperator
	if node.GetNodeType() == graph.OperatorNode {
		operation = node.GetLabel()
	}
	return w.evaluateSubtree(ctx, edges, operation, evalLeaf)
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
func (w *walker) evalConditioned(ctx context.Context, edges []*graph.WeightedAuthorizationModelEdge, operation string, rows []adapter.TupleRow) (*Response, error) {
	evalLeaf := func(ctx context.Context, l leaf) (branchResult, error) {
		ok, err := w.conditionedLeafSatisfied(ctx, l, rows)
		if err != nil {
			return branchResult{}, err
		}
		if ok {
			return branchResult{state: branchTrue}, nil
		}
		return branchResult{state: branchFalse}, nil
	}
	res, err := w.evaluateSubtree(ctx, edges, operation, evalLeaf)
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
