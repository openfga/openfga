package postgres

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openfga/openfga/pkg/storage/adapter/ast"
)

func TestSubjectValue(t *testing.T) {
	tests := []struct {
		name      string
		node      ast.RewriteNode
		subjectID string
		want      string
	}{
		{
			name:      "concrete_user",
			node:      ast.RewriteNode{Kind: ast.RewriteThis, SubjectType: "user"},
			subjectID: "anne",
			want:      "user:anne",
		},
		{
			name:      "wildcard",
			node:      ast.RewriteNode{Kind: ast.RewriteThis, SubjectType: "user:*"},
			subjectID: "anne",
			want:      "user:*",
		},
		{
			name:      "userset",
			node:      ast.RewriteNode{Kind: ast.RewriteThis, SubjectType: "group", SubjectRelation: "member"},
			subjectID: "eng",
			want:      "group:eng#member",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, subjectValue(&tt.node, tt.subjectID))
		})
	}
}

func TestCollectDirectLeaves(t *testing.T) {
	// viewer: [user with condA, user:*] -> computed owner@[user]; a duplicate This is deduped.
	sub := ast.Subproblem{
		ObjectType:     "document",
		ObjectRelation: "viewer",
		Rewrite: []ast.RewriteNode{
			{Kind: ast.RewriteUnion, Children: []int32{1, 2, 3, 4}},
			{Kind: ast.RewriteThis, SubjectType: "user", Condition: "condA"},
			{Kind: ast.RewriteThis, SubjectType: "user:*"},
			{Kind: ast.RewriteComputed, Relation: "owner", SubjectType: "user"},
			{Kind: ast.RewriteThis, SubjectType: "user", Condition: "condA"}, // duplicate of node 1
		},
	}

	got := collectDirectLeaves(sub, "anne")
	want := []directLeaf{
		{relation: "viewer", user: "user:anne", condition: "condA"},
		{relation: "viewer", user: "user:*", condition: ""},
		{relation: "owner", user: "user:anne", condition: ""},
	}
	require.Equal(t, want, got)
}

func TestWriteHavingExpr_ConstTrueExclusionBase(t *testing.T) {
	// (true but not editor): the base was decided true upstream, so it compiles to a const-true
	// leaf and the exclusion stays `TRUE AND NOT <editor>`.
	sub := ast.Subproblem{
		ObjectType:     "document",
		ObjectRelation: "viewer",
		Rewrite: []ast.RewriteNode{
			{Kind: ast.RewriteExclusion, Children: []int32{1, 2}},
			{Kind: ast.RewriteConstTrue},
			{Kind: ast.RewriteComputed, Relation: "editor", SubjectType: "user"},
		},
	}

	var sb strings.Builder
	var args []any
	require.NoError(t, writeHavingExpr(&sb, &args, sub, "anne", 0))

	require.Equal(t,
		"(TRUE AND NOT COUNT(*) FILTER (WHERE t.relation = $1 AND t._user = $2) > 0)",
		sb.String(),
	)
	require.Equal(t, []any{"editor", "user:anne"}, args)
}

func TestBuildConditionedQuery(t *testing.T) {
	t.Run("no_direct_leaves", func(t *testing.T) {
		sub := ast.Subproblem{ObjectType: "document", ObjectRelation: "viewer"}
		q, args := buildConditionedQuery("store1", sub, "anne", []string{"1"})
		require.Empty(t, q)
		require.Nil(t, args)
	})

	t.Run("single_unconditioned_leaf", func(t *testing.T) {
		sub := ast.Subproblem{
			ObjectType:     "document",
			ObjectRelation: "viewer",
			Rewrite:        []ast.RewriteNode{{Kind: ast.RewriteThis, SubjectType: "user"}},
		}
		q, args := buildConditionedQuery("store1", sub, "anne", []string{"1"})

		want := conditionedPrefix +
			"(t.relation = $4 AND t._user = $5 AND (t.condition_name IS NULL OR t.condition_name = '')))"
		require.Equal(t, want, q)
		require.Equal(t, []any{"store1", "document", []string{"1"}, "viewer", "user:anne"}, args)
	})

	t.Run("conditioned_and_wildcard_pairing", func(t *testing.T) {
		// viewer: [user with condA, user:*]
		sub := ast.Subproblem{
			ObjectType:     "document",
			ObjectRelation: "viewer",
			Rewrite: []ast.RewriteNode{
				{Kind: ast.RewriteUnion, Children: []int32{1, 2}},
				{Kind: ast.RewriteThis, SubjectType: "user", Condition: "condA"},
				{Kind: ast.RewriteThis, SubjectType: "user:*"},
			},
		}
		q, args := buildConditionedQuery("store1", sub, "anne", []string{"1"})

		want := conditionedPrefix +
			"(t.relation = $4 AND t._user = $5 AND t.condition_name = $6)" +
			" OR " +
			"(t.relation = $7 AND t._user = $8 AND (t.condition_name IS NULL OR t.condition_name = '')))"
		require.Equal(t, want, q)
		require.Equal(t, []any{
			"store1", "document", []string{"1"},
			"viewer", "user:anne", "condA",
			"viewer", "user:*",
		}, args)
	})
}
