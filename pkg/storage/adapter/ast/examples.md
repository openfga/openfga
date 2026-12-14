# Subproblem rewrite AST examples

These examples show how to construct `Subproblem` values for the common
resolution shapes the adapter receives. All child references are `int32`
indices into the owning `Subproblem.Rewrite` slice, which is always rooted at
index `0`.

The subject of a direct edge lives on the node: `RewriteThis` and
`RewriteComputed` carry `SubjectType` (and, for a userset target,
`SubjectRelation`). A public wildcard is encoded as `SubjectType: "<type>:*"`.

There are no dedicated hop kinds. A userset hop (`[group#member]`) is a
`RewriteThis` node with `SubjectType` and `SubjectRelation` set. A
tuple-to-userset hop (`member from parent`) is a `RewriteComputed` node whose
`Relation` is the tupleset relation (`parent`), with `SubjectType` and
`SubjectRelation` set to the target. In both cases `Children` point at the
expression evaluated on the target.

A node doesn't say which object type it applies to. That comes from where it
sits in the tree:

- At the root, or under only set operators, it applies to the `Subproblem`'s
  `ObjectType#ObjectRelation`.
- Under a hop, it applies to the hop's `SubjectType#SubjectRelation`.

So under a `group#member` hop, `RewriteThis` means the direct assignment of
`group#member`, and `RewriteComputed{Relation: "owner"}` means `group#owner`.

`Weight` is the subproblem's resolved weight and `HasConditions` records
whether any leaf carries a named condition. A conditioned subproblem makes
`Solve` gather candidate tuples for in-app CEL instead of returning a boolean.
A frontier subproblem — a hop node (TTU or userset) with no children (weight 3+) —
makes `Solve` return the intermediate object-id frontier (rows whose `ObjectID` is
the intermediate id), which the engine then continues resolving from.
`Subproblem.IsFrontier()` returns true even for a non-frontier subproblem with
conditions, since rows are returned instead of a boolean.

## Weight-one: direct subproblem

`(This ∩ owner) \ editor` evaluated directly on `document#viewer`.

Model DSL:

```
type user

type document
  relations
    define owner: [user]
    define editor: [user]
    define viewer: ([user] and owner) but not editor
```

```go
w1 := Subproblem{
	ObjectType:     "document",
	ObjectRelation: "viewer",
	Weight: 1,
	HasConditions: false,
	Rewrite: []RewriteNode{
		{Kind: RewriteExclusion, Children: []int32{1, 4}},
		{Kind: RewriteIntersection, Children: []int32{2, 3}},
		{Kind: RewriteThis, SubjectType: "user"},
		{Kind: RewriteComputed, Relation: "owner", SubjectType: "user"},
		{Kind: RewriteComputed, Relation: "editor", SubjectType: "user"},
	},
}
```

## Weight-one: direct with public wildcard

`document#viewer: [user, user:*]` — a concrete user or anyone. The two
assignable types are sibling `RewriteThis` nodes under a union.

Model DSL:

```
type user

type document
  relations
    define viewer: [user, user:*]
```

```go
w1Wildcard := Subproblem{
	ObjectType:     "document",
	ObjectRelation: "viewer",
	Weight: 1,
	HasConditions: false,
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
is `[user] or owner`. The hop is a `RewriteComputed` on the tupleset relation
`parent`; its `Children` point at the target expression evaluated on
`(SubjectType, SubjectRelation)`.

Model DSL:

```
type user

type group
  relations
    define owner: [user]
    define member: [user] or owner

type document
  relations
    define parent: [group]
    define viewer: member from parent
```

```go
w2TTU := Subproblem{
	ObjectType:     "document",
	ObjectRelation: "viewer",
	Weight: 2,
	HasConditions: false,
	Rewrite: []RewriteNode{
		// 0 (root): document#parent -> group#member -> node 1
		{
			Kind:            RewriteComputed,
			Relation:        "parent",
			SubjectType:     "group",
			SubjectRelation: "member",
			Children:        []int32{1},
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

Model DSL:

```
type user

type group
  relations
    define owner: [user]
    define editor: [user]
    define member: ([user] and owner) but not editor

type document
  relations
    define viewer: [group#member]
```

```go
w2Userset := Subproblem{
	ObjectType:     "document",
	ObjectRelation: "viewer",
	Weight: 2,
	HasConditions: false,
	Rewrite: []RewriteNode{
		// 0 (root): document#viewer@[group#member] -> node 1
		{
			Kind:            RewriteThis,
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

## Weight-one: nested set operations with a shared node

`document#viewer: (editor or (owner and member)) but not (editor and banned)` —
set operators nest to arbitrary depth. The arena is a DAG: a computed node that
appears in more than one operation is interned to a single slot and referenced
by index from each parent. Here `editor` (node 3) is shared by both the union
and the exclusion's subtract.

Model DSL:

```
type user

type document
  relations
    define owner: [user]
    define member: [user]
    define editor: [user]
    define banned: [user]
    define viewer: (editor or (owner and member)) but not (editor and banned)
```

```go
w1Nested := Subproblem{
	ObjectType:     "document",
	ObjectRelation: "viewer",
	Weight: 1,
	HasConditions: false,
	Rewrite: []RewriteNode{
		// 0 (root): (editor ∪ (owner ∩ member)) \ (editor ∩ banned)
		{Kind: RewriteExclusion, Children: []int32{1, 2}},
		// 1: editor ∪ (owner ∩ member)
		{Kind: RewriteUnion, Children: []int32{3, 4}},
		// 2: editor ∩ banned
		{Kind: RewriteIntersection, Children: []int32{3, 5}},
		// 3: document#editor@[user] — shared by nodes 1 and 2
		{Kind: RewriteComputed, Relation: "editor", SubjectType: "user"},
		// 4: owner ∩ member
		{Kind: RewriteIntersection, Children: []int32{6, 7}},
		// 5: document#banned@[user]
		{Kind: RewriteComputed, Relation: "banned", SubjectType: "user"},
		// 6: document#owner@[user]
		{Kind: RewriteComputed, Relation: "owner", SubjectType: "user"},
		// 7: document#member@[user]
		{Kind: RewriteComputed, Relation: "member", SubjectType: "user"},
	},
}
```

## Weight-one: with a condition

`document#viewer: [user with in_region] or owner`. The conditioned leaf carries
`Condition`, so `HasConditions` is true and `Solve` returns candidate rows for
in-app CEL rather than a boolean.

Model DSL:

```
type user

type document
  relations
    define owner: [user]
    define viewer: [user with in_region] or owner

condition in_region(region: string) {
  region == "us"
}
```

```go
w1Conditioned := Subproblem{
	ObjectType:     "document",
	ObjectRelation: "viewer",
	Weight: 1,
	HasConditions: true,
	Rewrite: []RewriteNode{
		// 0 (root): This@[user with in_region] ∪ owner
		{Kind: RewriteUnion, Children: []int32{1, 2}},
		// 1: document#viewer@[user with in_region]
		{Kind: RewriteThis, SubjectType: "user", Condition: "in_region"},
		// 2: document#owner@[user]
		{Kind: RewriteComputed, Relation: "owner", SubjectType: "user"},
	},
}
```

## Weight-two: with a condition

`document#viewer` via `document#parent -> group#member`, where `group#member`
is `[user with in_region]`. A condition anywhere in the tree sets
`HasConditions`, so `Solve` gathers rows for in-app CEL rather than returning
a boolean. The hop still has a child, so this is not a traditional frontier,
but because there are conditions, tuples are returned and `IsFrontier()` returns true.

Model DSL:

```
type user

type group
  relations
    define member: [user with in_region]

type document
  relations
    define parent: [group]
    define viewer: member from parent

condition in_region(region: string) {
  region == "us"
}
```

```go
w2Conditioned := Subproblem{
	ObjectType:     "document",
	ObjectRelation: "viewer",
	Weight: 2,
	HasConditions: true,
	Rewrite: []RewriteNode{
		// 0 (root): document#parent -> group#member -> node 1
		{
			Kind:            RewriteComputed,
			Relation:        "parent",
			SubjectType:     "group",
			SubjectRelation: "member",
			Children:        []int32{1},
		},
		// 1: group#member@[user with in_region]
		{Kind: RewriteThis, SubjectType: "user", Condition: "in_region"},
	},
}
```

## Weight-three relation: frontier subproblem

`document#viewer: viewer from parent`, `folder#viewer: [group#member]`,
`group#member: [user]` is weight-three, so it cannot resolve in one query. The
engine resolves it a hop at a time: it first hands the solver a subproblem
whose root hop has **no children** — the frontier signal — with `Weight` 3.
`Solve` returns rows whose `ObjectID` is the intermediate `folder` id (the
document's parents via `parent`); the engine then issues the next subproblem
(`folder#viewer`) over that frontier. `SubjectRelation` is still set so the node
is recognizable as a hop, but with no `Children` the target relation is not
resolved at this step.

Model DSL:

```
type user

type group
  relations
    define member: [user]

type folder
  relations
    define viewer: [group#member]

type document
  relations
    define parent: [folder]
    define viewer: viewer from parent
```

```go
w3Frontier := Subproblem{
	ObjectType:     "document",
	ObjectRelation: "viewer",
	Weight: 3,
	HasConditions: false,
	Rewrite: []RewriteNode{
		// 0 (root): document#parent, no children -> return the folder frontier (the document's parents)
		{
			Kind:            RewriteComputed,
			Relation:        "parent",
			SubjectType:     "folder",
			SubjectRelation: "viewer",
		},
	},
}
```
