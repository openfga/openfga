package sqlite

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openfga/openfga/pkg/storage/adapter/ast"
)

func TestSubjectCols(t *testing.T) {
	tests := []struct {
		name            string
		node            ast.RewriteNode
		subjectID       string
		typ, id, subjRl string
	}{
		{
			name:      "concrete_user",
			node:      ast.RewriteNode{Kind: ast.RewriteThis, SubjectType: "user"},
			subjectID: "anne",
			typ:       "user", id: "anne", subjRl: "",
		},
		{
			name:      "wildcard",
			node:      ast.RewriteNode{Kind: ast.RewriteThis, SubjectType: "user:*"},
			subjectID: "anne",
			typ:       "user", id: "*", subjRl: "",
		},
		{
			name:      "userset",
			node:      ast.RewriteNode{Kind: ast.RewriteThis, SubjectType: "group", SubjectRelation: "member"},
			subjectID: "eng",
			typ:       "group", id: "eng", subjRl: "member",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			typ, id, subjRl := subjectCols(&tt.node, tt.subjectID)
			require.Equal(t, tt.typ, typ)
			require.Equal(t, tt.id, id)
			require.Equal(t, tt.subjRl, subjRl)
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
		{relation: "viewer", subjType: "user", subjID: "anne", subjRel: "", condition: "condA"},
		{relation: "viewer", subjType: "user", subjID: "*", subjRel: "", condition: ""},
		{relation: "owner", subjType: "user", subjID: "anne", subjRel: "", condition: ""},
	}
	require.Equal(t, want, got)
}

func TestComputeColumnPins(t *testing.T) {
	t.Run("all_invariant", func(t *testing.T) {
		pins := computeColumnPins([]directLeaf{
			{relation: "viewer", subjType: "user", subjID: "anne", subjRel: ""},
		})
		require.True(t, pins.pinRelation())
		require.True(t, pins.pinType())
		require.True(t, pins.pinID())
		require.True(t, pins.pinUserRel())
	})

	t.Run("wildcard_makes_id_vary", func(t *testing.T) {
		pins := computeColumnPins([]directLeaf{
			{relation: "viewer", subjType: "user", subjID: "anne", subjRel: ""},
			{relation: "viewer", subjType: "user", subjID: "*", subjRel: ""},
		})
		require.True(t, pins.pinRelation())
		require.True(t, pins.pinType())
		require.False(t, pins.pinID()) // anne vs * must stay per-leaf
		require.Equal(t, []string{"anne", "*"}, pins.ids)
		require.True(t, pins.pinUserRel())
	})

	t.Run("mixed_relations_vary", func(t *testing.T) {
		pins := computeColumnPins([]directLeaf{
			{relation: "viewer", subjType: "user", subjID: "anne", subjRel: ""},
			{relation: "owner", subjType: "user", subjID: "anne", subjRel: ""},
		})
		require.False(t, pins.pinRelation())
		require.Equal(t, []string{"viewer", "owner"}, pins.relations)
		require.True(t, pins.pinType())
		require.True(t, pins.pinID())
	})
}

func TestBuildUnconditionalQuery(t *testing.T) {
	t.Run("no_direct_leaves", func(t *testing.T) {
		sub := ast.Subproblem{
			ObjectType: "document", ObjectRelation: "viewer",
			Rewrite: []ast.RewriteNode{{Kind: ast.RewriteConstTrue}},
		}
		q, args, err := buildUnconditionalQuery("store1", sub, "anne", []string{"1"})
		require.NoError(t, err)
		require.Empty(t, q)
		require.Nil(t, args)
	})

	t.Run("single_leaf_all_pinned", func(t *testing.T) {
		// All subject columns are invariant, so each is pinned in WHERE and the HAVING FILTER
		// collapses to a bare COUNT(*) > 0.
		sub := ast.Subproblem{
			ObjectType: "document", ObjectRelation: "viewer",
			Rewrite: []ast.RewriteNode{{Kind: ast.RewriteThis, SubjectType: "user"}},
		}
		q, args, err := buildUnconditionalQuery("store1", sub, "anne", []string{"1"})
		require.NoError(t, err)
		want := "SELECT EXISTS (\n" +
			"  SELECT 1\n" +
			"  FROM tuple\n" +
			"  WHERE store = ?\n" +
			"    AND object_type = ?\n" +
			"    AND object_id IN (?)\n" +
			"    AND relation = ?\n" +
			"    AND user_object_type = ?\n" +
			"    AND user_object_id = ?\n" +
			"    AND user_relation = ?\n" +
			"    AND (condition_name IS NULL OR condition_name = '')\n" +
			"  GROUP BY object_id\n" +
			"  HAVING COUNT(*) > 0\n" +
			")"
		require.Equal(t, want, q)
		require.Equal(t, []any{"store1", "document", "1", "viewer", "user", "anne", ""}, args)
	})

	t.Run("wildcard_keeps_id_in_filter", func(t *testing.T) {
		// viewer: [user, user:*] — user_object_id varies (anne vs *) so it stays in each FILTER,
		// while relation/type/user_relation are pinned in WHERE.
		sub := ast.Subproblem{
			ObjectType: "document", ObjectRelation: "viewer",
			Rewrite: []ast.RewriteNode{
				{Kind: ast.RewriteUnion, Children: []int32{1, 2}},
				{Kind: ast.RewriteThis, SubjectType: "user"},
				{Kind: ast.RewriteThis, SubjectType: "user:*"},
			},
		}
		q, args, err := buildUnconditionalQuery("store1", sub, "anne", []string{"1"})
		require.NoError(t, err)
		want := "SELECT EXISTS (\n" +
			"  SELECT 1\n" +
			"  FROM tuple\n" +
			"  WHERE store = ?\n" +
			"    AND object_type = ?\n" +
			"    AND object_id IN (?)\n" +
			"    AND relation = ?\n" +
			"    AND user_object_type = ?\n" +
			"    AND user_object_id IN (?, ?)\n" +
			"    AND user_relation = ?\n" +
			"    AND (condition_name IS NULL OR condition_name = '')\n" +
			"  GROUP BY object_id\n" +
			"  HAVING (COUNT(*) FILTER (WHERE user_object_id = ?) > 0 OR COUNT(*) FILTER (WHERE user_object_id = ?) > 0)\n" +
			")"
		require.Equal(t, want, q)
		require.Equal(t, []any{
			"store1", "document", "1",
			"viewer", "user", "anne", "*", "",
			"anne", "*",
		}, args)
	})

	t.Run("mixed_relations_keep_relation_in_filter", func(t *testing.T) {
		// viewer: [user] or owner — relation varies, so it stays in each FILTER.
		sub := ast.Subproblem{
			ObjectType: "document", ObjectRelation: "viewer",
			Rewrite: []ast.RewriteNode{
				{Kind: ast.RewriteUnion, Children: []int32{1, 2}},
				{Kind: ast.RewriteThis, SubjectType: "user"},
				{Kind: ast.RewriteComputed, Relation: "owner", SubjectType: "user"},
			},
		}
		q, args, err := buildUnconditionalQuery("store1", sub, "anne", []string{"1"})
		require.NoError(t, err)
		want := "SELECT EXISTS (\n" +
			"  SELECT 1\n" +
			"  FROM tuple\n" +
			"  WHERE store = ?\n" +
			"    AND object_type = ?\n" +
			"    AND object_id IN (?)\n" +
			"    AND relation IN (?, ?)\n" +
			"    AND user_object_type = ?\n" +
			"    AND user_object_id = ?\n" +
			"    AND user_relation = ?\n" +
			"    AND (condition_name IS NULL OR condition_name = '')\n" +
			"  GROUP BY object_id\n" +
			"  HAVING (COUNT(*) FILTER (WHERE relation = ?) > 0 OR COUNT(*) FILTER (WHERE relation = ?) > 0)\n" +
			")"
		require.Equal(t, want, q)
		require.Equal(t, []any{
			"store1", "document", "1",
			"viewer", "owner", "user", "anne", "",
			"viewer", "owner",
		}, args)
	})

	t.Run("const_true_exclusion_base", func(t *testing.T) {
		// (true but not editor): the single excluded leaf's columns are all invariant, so they are
		// pinned in WHERE and the negated FILTER collapses to NOT COUNT(*) > 0.
		sub := ast.Subproblem{
			ObjectType: "document", ObjectRelation: "viewer",
			Rewrite: []ast.RewriteNode{
				{Kind: ast.RewriteExclusion, Children: []int32{1, 2}},
				{Kind: ast.RewriteConstTrue},
				{Kind: ast.RewriteComputed, Relation: "editor", SubjectType: "user"},
			},
		}
		q, args, err := buildUnconditionalQuery("store1", sub, "anne", []string{"1"})
		require.NoError(t, err)
		want := "SELECT EXISTS (\n" +
			"  SELECT 1\n" +
			"  FROM tuple\n" +
			"  WHERE store = ?\n" +
			"    AND object_type = ?\n" +
			"    AND object_id IN (?)\n" +
			"    AND relation = ?\n" +
			"    AND user_object_type = ?\n" +
			"    AND user_object_id = ?\n" +
			"    AND user_relation = ?\n" +
			"    AND (condition_name IS NULL OR condition_name = '')\n" +
			"  GROUP BY object_id\n" +
			"  HAVING (1 AND NOT COUNT(*) > 0)\n" +
			")"
		require.Equal(t, want, q)
		require.Equal(t, []any{"store1", "document", "1", "editor", "user", "anne", ""}, args)
	})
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
			ObjectType: "document", ObjectRelation: "viewer",
			Rewrite: []ast.RewriteNode{{Kind: ast.RewriteThis, SubjectType: "user"}},
		}
		q, args := buildConditionedQuery("store1", sub, "anne", []string{"1"})
		want := "SELECT user_object_id, relation, COALESCE(condition_name, ''), condition_context\n" +
			"FROM tuple\n" +
			"WHERE store = ?\n" +
			"  AND object_type = ?\n" +
			"  AND object_id IN (?)\n" +
			"  AND relation = ?\n" +
			"  AND user_object_type = ?\n" +
			"  AND user_object_id = ?\n" +
			"  AND user_relation = ?\n" +
			"  AND (((condition_name IS NULL OR condition_name = '')))"
		require.Equal(t, want, q)
		require.Equal(t, []any{"store1", "document", "1", "viewer", "user", "anne", ""}, args)
	})

	t.Run("conditioned_and_wildcard_pairing", func(t *testing.T) {
		// viewer: [user with condA, user:*] — user_object_id varies and conditions differ per leaf,
		// so each OR term keeps its id and condition while relation/type/user_relation are pinned.
		sub := ast.Subproblem{
			ObjectType: "document", ObjectRelation: "viewer",
			Rewrite: []ast.RewriteNode{
				{Kind: ast.RewriteUnion, Children: []int32{1, 2}},
				{Kind: ast.RewriteThis, SubjectType: "user", Condition: "condA"},
				{Kind: ast.RewriteThis, SubjectType: "user:*"},
			},
		}
		q, args := buildConditionedQuery("store1", sub, "anne", []string{"1"})
		want := "SELECT user_object_id, relation, COALESCE(condition_name, ''), condition_context\n" +
			"FROM tuple\n" +
			"WHERE store = ?\n" +
			"  AND object_type = ?\n" +
			"  AND object_id IN (?)\n" +
			"  AND relation = ?\n" +
			"  AND user_object_type = ?\n" +
			"  AND user_object_id IN (?, ?)\n" +
			"  AND user_relation = ?\n" +
			"  AND ((user_object_id = ? AND condition_name = ?)" +
			" OR " +
			"(user_object_id = ? AND (condition_name IS NULL OR condition_name = '')))"
		require.Equal(t, want, q)
		require.Equal(t, []any{
			"store1", "document", "1",
			"viewer", "user", "anne", "*", "",
			"anne", "condA", "*",
		}, args)
	})
}
