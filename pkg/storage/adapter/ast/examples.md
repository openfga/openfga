# Subproblem rewrite AST examples

These examples show how to construct `Subproblem` values for the common
resolution shapes the adapter receives. All child references are `int32`
indices into the owning `Subproblem.Rewrite` slice, which is always rooted at
index `0`.

The subject of a direct edge lives on the node: `RewriteThis` and
`RewriteComputed` carry `SubjectType` (and, for a userset target,
`SubjectRelation`). A public wildcard is encoded as `SubjectType: "<type>:*"`.

## Weight-one: direct subproblem

`(This ∩ owner) \ editor` evaluated directly on `document#viewer`.

```go
w1 := Subproblem{
	ObjectType:     "document",
	ObjectRelation: "viewer",
	Rewrite: []RewriteNode{
		// 0 (root): (This ∩ owner) \ editor
		{Kind: RewriteExclusion, Children: []int32{1, 4}},
		// 1: This ∩ owner
		{Kind: RewriteIntersection, Children: []int32{2, 3}},
		// 2: document#viewer@[user]
		{Kind: RewriteThis, SubjectType: "user"},
		// 3: document#owner@[user]
		{Kind: RewriteComputed, Relation: "owner", SubjectType: "user"},
		// 4: document#editor@[user]
		{Kind: RewriteComputed, Relation: "editor", SubjectType: "user"},
	},
}
```

## Weight-one: direct with public wildcard

`document#viewer: [user, user:*]` — a concrete user or anyone. The two
assignable types are sibling `RewriteThis` nodes under a union.

```go
w1Wildcard := Subproblem{
	ObjectType:     "document",
	ObjectRelation: "viewer",
	Rewrite: []RewriteNode{
		// 0 (root): This@[user] OR This@[user:*]
		{Kind: RewriteUnion, Children: []int32{1, 2}},
		// 1: document#viewer@[user]
		{Kind: RewriteThis, SubjectType: "user"},
		// 2: document#viewer@[user:*]
		{Kind: RewriteThis, SubjectType: "user:*"},
	},
}
```

## Weight-two: tuple-to-userset hop

`document#viewer` via `document#parent -> group#member`, where `group#member`
is `[user] or owner`. The hop node's `Children` point at the target
expression evaluated on `(SubjectType, SubjectRelation)`.

```go
w2TTU := Subproblem{
	ObjectType:     "document",
	ObjectRelation: "viewer",
	Rewrite: []RewriteNode{
		// 0 (root): document#parent -> group#member -> node 1
		{
			Kind:             RewriteTupleToUserset,
			TuplesetRelation: "parent",
			SubjectType:      "group",
			SubjectRelation:  "member",
			Children:         []int32{1},
		},
		// 1: group#member ([user] or owner)
		{Kind: RewriteUnion, Children: []int32{2, 3}},
		// 2: group#member@[user]
		{Kind: RewriteThis, SubjectType: "user"},
		// 3: group#owner@[user]
		{Kind: RewriteComputed, Relation: "owner", SubjectType: "user"},
	},
}
```

## Weight-two: userset hop

`document#viewer@[group#member]`, where `group#member` is
`(This ∩ owner) \ editor`.

```go
w2Userset := Subproblem{
	ObjectType:     "document",
	ObjectRelation: "viewer",
	Rewrite: []RewriteNode{
		// 0 (root): document#viewer@[group#member] -> node 1
		{
			Kind:            RewriteUserset,
			SubjectType:     "group",
			SubjectRelation: "member",
			Children:        []int32{1},
		},
		// 1: (This ∩ owner) \ editor on group#member
		{Kind: RewriteExclusion, Children: []int32{2, 5}},
		// 2: This ∩ owner
		{Kind: RewriteIntersection, Children: []int32{3, 4}},
		// 3: group#member@[user]
		{Kind: RewriteThis, SubjectType: "user"},
		// 4: group#owner@[user]
		{Kind: RewriteComputed, Relation: "owner", SubjectType: "user"},
		// 5: group#editor@[user]
		{Kind: RewriteComputed, Relation: "editor", SubjectType: "user"},
	},
}
```
