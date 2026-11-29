package ast

w1 := Subproblem{
	ObjectType:     "document",
	ObjectRelation: "viewer",
	SubjectType:    "user",
	Rewrite: []RewriteNode{
		// 0 (root): (This ∩ owner) \ editor
		{Kind: RewriteExclusion, Children: []int32{1, 4}},
		// 1: This ∩ owner
		{Kind: RewriteIntersection, Children: []int32{2, 3}},
		// 2: document#viewer@[user]
		{Kind: RewriteThis},
		// 3: document#owner
		{Kind: RewriteComputed, Relation: "owner"},
		// 4: document#editor
		{Kind: RewriteComputed, Relation: "editor"},
	},
}

w2TTU := Subproblem{
	ObjectType:     "document",
	ObjectRelation: "viewer",
	SubjectType:    "user",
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
		{Kind: RewriteThis},
		// 3: group#owner
		{Kind: RewriteComputed, Relation: "owner"},
	},
}

w2Userset := Subproblem{
	ObjectType:     "document",
	ObjectRelation: "viewer",
	SubjectType:    "user",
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
		{Kind: RewriteThis},
		// 4: group#owner
		{Kind: RewriteComputed, Relation: "owner"},
		// 5: group#editor
		{Kind: RewriteComputed, Relation: "editor"},
	},
}

