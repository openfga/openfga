package tuple

import (
	"regexp"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/structpb"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"
)

var (
	userIDRegex   = regexp.MustCompile(`^[^:#\s\x00\p{Cc}]+$`)
	objectRegex   = regexp.MustCompile(`^[^:#\s\x00\p{Cc}]+:[^#:\s\x00\p{Cc}]+$`)
	userSetRegex  = regexp.MustCompile(`^[^:#\s\x00\p{Cc}]+:[^#:*\s\x00\p{Cc}]+#[^:#*\s\x00\p{Cc}]+$`)
	relationRegex = regexp.MustCompile(`^[^:#@\s\x00\p{Cc}]+$`)
)

// MustNewStruct returns a new *structpb.Struct or panics
// on error. The new *structpb.Struct value is built from
// the map m.
func MustNewStruct(m map[string]any) *structpb.Struct {
	s, err := structpb.NewStruct(m)
	if err == nil {
		return s
	}
	panic(err)
}

func TestTupleKeys_Len(t *testing.T) {
	tuples := TupleKeys{
		NewTupleKey("document:A", "relationA", "user:A"),
		NewTupleKey("document:B", "relationB", "user:B"),
	}
	require.Equal(t, 2, tuples.Len())
}

func TestTupleKeys_Swap(t *testing.T) {
	tuples := TupleKeys{
		NewTupleKey("document:A", "relationA", "user:A"),
		NewTupleKey("document:B", "relationB", "user:B"),
	}
	tuples.Swap(0, 1)
	require.Equal(t, "document:B", tuples[0].GetObject())
	require.Equal(t, "document:A", tuples[1].GetObject())
}

func TestTupleKeys_Less(t *testing.T) {
	var cases = map[string]struct {
		value TupleKeys
		i     int
		j     int
		ij    bool
		ji    bool
	}{
		"object": {
			value: TupleKeys{
				NewTupleKey("document:A", "relationA", "user:A"),
				NewTupleKey("document:B", "relationA", "user:A"),
			},
			i:  0,
			j:  1,
			ij: true,
			ji: false,
		},
		"relation": {
			value: TupleKeys{
				NewTupleKey("document:A", "relationA", "user:A"),
				NewTupleKey("document:A", "relationB", "user:A"),
			},
			i:  0,
			j:  1,
			ij: true,
			ji: false,
		},
		"user": {
			value: TupleKeys{
				NewTupleKey("document:A", "relationA", "user:A"),
				NewTupleKey("document:A", "relationA", "user:B"),
			},
			i:  0,
			j:  1,
			ij: true,
			ji: false,
		},
		"condition": {
			value: TupleKeys{
				NewTupleKeyWithCondition("document:A", "relationA", "user:A", "testA", MustNewStruct(map[string]any{
					"key": "value",
				})),
				NewTupleKeyWithCondition("document:A", "relationA", "user:A", "testB", MustNewStruct(map[string]any{
					"key": "value",
				})),
			},
			i:  0,
			j:  1,
			ij: true,
			ji: false,
		},
		"nil_condition": {
			value: TupleKeys{
				NewTupleKey("document:A", "relationA", "user:A"),
				NewTupleKeyWithCondition("document:A", "relationA", "user:A", "test", MustNewStruct(map[string]any{
					"key": "value",
				})),
			},
			i:  0,
			j:  1,
			ij: true,
			ji: false,
		},
	}

	for name, test := range cases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, test.ij, test.value.Less(test.i, test.j))
			require.Equal(t, test.ji, test.value.Less(test.j, test.i))
		})
	}
}

func TestTuple_Getters(t *testing.T) {
	tupleKey := &openfgav1.TupleKey{
		Object:   "document:A",
		Relation: "relationA",
		User:     "user:A",
	}
	tup := From(tupleKey)

	t.Run("get_object", func(t *testing.T) {
		require.Equal(t, "document:A", tup.GetObject())
	})

	t.Run("get_relation", func(t *testing.T) {
		require.Equal(t, "relationA", tup.GetRelation())
	})

	t.Run("get_user", func(t *testing.T) {
		require.Equal(t, "user:A", tup.GetUser())
	})
}

func TestTuple_String(t *testing.T) {
	tupleKey := &openfgav1.TupleKey{
		Object:   "document:A",
		Relation: "relationA",
		User:     "user:A",
	}

	result := From(tupleKey).String()
	require.Equal(t, "document:A#relationA@user:A", result)
}

func TestSplitObjectId(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		objectID                string
		expectedTypeAndRelation string
		expectedOID             string
	}{
		{
			name: "empty",
		},
		{
			name:                    "type_only",
			objectID:                "foo:",
			expectedTypeAndRelation: "foo",
		},

		{
			name:        "no_separator",
			objectID:    "foo",
			expectedOID: "foo",
		},
		{
			name:                    "missing_type",
			objectID:                ":foo",
			expectedTypeAndRelation: "",
			expectedOID:             "foo",
		},
		{
			name:                    "valid_input_with_relation",
			objectID:                "foo#bar:baz",
			expectedTypeAndRelation: "foo#bar",
			expectedOID:             "baz",
		},
		{
			name:                    "valid_input_without_relation",
			objectID:                "foo:bar",
			expectedTypeAndRelation: "foo",
			expectedOID:             "bar",
		},
		{
			name:                    "separator_in_OID",
			objectID:                "url:https://bar/baz",
			expectedTypeAndRelation: "url",
			expectedOID:             "https://bar/baz",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			td, oid := SplitObject(tc.objectID)

			require.Equal(t, tc.expectedTypeAndRelation, td)
			require.Equal(t, tc.expectedOID, oid)
		})
	}
}

var outcome any

func BenchmarkTuple_String(b *testing.B) {
	tk := NewTupleKey("document:1", "viewer", "user:1")
	t := From(tk)

	var value string

	for b.Loop() {
		value = t.String()
	}
	outcome = value
}

func BenchmarkUserProtoToString_Wildcard(b *testing.B) {
	var obj openfgav1.User_Wildcard
	var wildcard openfgav1.TypedWildcard
	wildcard.Type = "user"
	obj.Wildcard = &wildcard
	var user openfgav1.User
	user.User = &obj

	var value string

	for b.Loop() {
		value = UserProtoToString(&user)
	}
	outcome = value
}

func BenchmarkUserProtoToString_Userset(b *testing.B) {
	var obj openfgav1.User_Userset
	var userset openfgav1.UsersetUser
	userset.Type = "group"
	userset.Id = "1"
	userset.Relation = "member"
	obj.Userset = &userset
	var user openfgav1.User
	user.User = &obj

	var value string

	for b.Loop() {
		value = UserProtoToString(&user)
	}
	outcome = value
}

func BenchmarkUserProtoToString_Object(b *testing.B) {
	var userobj openfgav1.User_Object
	var obj openfgav1.Object
	obj.Type = "user"
	obj.Id = "1"
	userobj.Object = &obj
	var user openfgav1.User
	user.User = &userobj

	var value string

	for b.Loop() {
		value = UserProtoToString(&user)
	}
	outcome = value
}

func BenchmarkSplitObjectId(b *testing.B) {
	value := "hello:world"

	var part1, part2 string

	for b.Loop() {
		part1, part2 = SplitObject(value)
	}
	outcome = part1
	outcome = part2
}

func BenchmarkBuildObject(b *testing.B) {
	hello, world := "hello", "world"

	var object string

	for b.Loop() {
		object = BuildObject(hello, world)
	}
	outcome = object
}

func BenchmarkTupleKeyToString(b *testing.B) {
	tk := openfgav1.TupleKeyWithoutCondition{
		User:     "user:1",
		Relation: "member",
		Object:   "group:1",
	}

	var value string

	for b.Loop() {
		value = TupleKeyToString(&tk)
	}
	outcome = value
}

func BenchmarkFromUserParts(b *testing.B) {
	const (
		objectType string = "group"
		objectID   string = "1"
		relation   string = "member"
	)

	var value string

	for b.Loop() {
		value = FromUserParts(objectType, objectID, relation)
	}
	outcome = value
}

func BenchmarkTupleKeyWithConditionToString(b *testing.B) {
	tk := NewTupleKeyWithCondition("document:1", "viewer", "user:1", "test", nil)

	var value string

	for b.Loop() {
		value = TupleKeyWithConditionToString(tk)
	}
	outcome = value
}

func BenchmarkIsValidObject(b *testing.B) {
	value := "hello:world"

	var result bool

	for b.Loop() {
		result = IsValidObject(value)
	}
	outcome = result
}

func BenchmarkIsValidRelation(b *testing.B) {
	value := "viewer"

	var result bool

	for b.Loop() {
		result = IsValidRelation(value)
	}
	outcome = result
}

func BenchmarkIsValidUser(b *testing.B) {
	value := "group:1#member"

	var result bool

	for b.Loop() {
		result = IsValidUser(value)
	}
	outcome = result
}

func BenchmarkIsValidUserID(b *testing.B) {
	value := "some_identifier"

	var result bool

	for b.Loop() {
		result = IsValidUserID(value)
	}
	outcome = result
}

func BenchmarkIsValidUserset(b *testing.B) {
	value := "group:1#member"

	var result bool

	for b.Loop() {
		result = IsValidUserset(value)
	}
	outcome = result
}

func TestObjectKey(t *testing.T) {
	key := ObjectKey(&openfgav1.Object{
		Type: "document",
		Id:   "1",
	})
	require.Equal(t, "document:1", key)
}

func TestSplitObjectRelation(t *testing.T) {
	for _, tc := range []struct {
		name             string
		objectRelation   string
		expectedObject   string
		expectedRelation string
	}{
		{
			name: "empty",
		},
		{
			name:           "userset_with_no_separator",
			objectRelation: "github|foo@bar.com",
			expectedObject: "github|foo@bar.com",
		},
		{
			name:             "valid_input",
			objectRelation:   "foo:bar#baz",
			expectedObject:   "foo:bar",
			expectedRelation: "baz",
		},
		{
			name:           "trailing_separator",
			objectRelation: "foo:bar#",
			expectedObject: "foo:bar",
		},
		{
			name:             "#_in_objectid",
			objectRelation:   "foo:bar#baz#reader",
			expectedObject:   "foo:bar#baz",
			expectedRelation: "reader",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			obj, rel := SplitObjectRelation(tc.objectRelation)

			require.Equal(t, tc.expectedObject, obj)
			require.Equal(t, tc.expectedRelation, rel)
		})
	}
}

func FuzzIsValidObject(f *testing.F) {
	f.Add("")
	f.Add(" ")
	f.Add("\x00")
	f.Add("fo o:bar")
	f.Add("repo:sandcastle")
	f.Add("fga")
	f.Add("group#group1:member")
	f.Add("👽:🙀")

	f.Fuzz(func(t *testing.T, value string) {
		result := IsValidObject(value)

		require.Equal(t, result, IsValidObject(value), "failed idempotence: '%s' -- '%X'", value, value)
		require.Equal(t, objectRegex.MatchString(value), result, "failed accuracy: '%s' -- '%X'", value, value)
	})
}

func FuzzIsValidRelation(f *testing.F) {
	f.Add("")
	f.Add(" ")
	f.Add("\x00")
	f.Add("fo o:bar")
	f.Add("imavalidrelation")
	f.Add("group#group1:member")
	f.Add("👽🙀✌️")

	f.Fuzz(func(t *testing.T, value string) {
		result := IsValidRelation(value)

		require.Equal(t, result, IsValidRelation(value), "failed idempotence: '%s' -- '%X'", value, value)
		require.Equal(t, relationRegex.MatchString(value), result, "failed accuracy: '%s' -- '%X'", value, value)
	})
}

func FuzzIsValidUserset(f *testing.F) {
	f.Add("")
	f.Add(" ")
	f.Add("\x00")
	f.Add("fo o:bar#baz")
	f.Add("\x00:bar#baz")
	f.Add("foo:\x00#baz")
	f.Add("foo:bar#\x00")
	f.Add("foo:bar")
	f.Add("foo")
	f.Add("👽:🙀#🥸")

	f.Fuzz(func(t *testing.T, value string) {
		result := IsValidUserset(value)

		require.Equal(t, result, IsValidUserset(value), "failed idempotence: '%s' -- '%X'", value, value)
		require.Equal(t, userSetRegex.MatchString(value), result, "failed accuracy: '%s' -- '%X'", value, value)
	})
}

func FuzzIsValidUserID(f *testing.F) {
	f.Add("")
	f.Add(" ")
	f.Add("\x00")
	f.Add("fo o:bar")
	f.Add("repo:sandcastle")
	f.Add("fga")
	f.Add("group#group1:member")
	f.Add("👽:🙀")

	f.Fuzz(func(t *testing.T, value string) {
		result := IsValidUserID(value)

		require.Equal(t, result, IsValidUserID(value), "failed idempotence: '%s' -- '%X'", value, value)
		require.Equal(t, userIDRegex.MatchString(value), result, "failed accuracy: '%s' -- '%X'", value, value)
	})
}

func FuzzIsValidUser(f *testing.F) {
	f.Add("")
	f.Add(" ")
	f.Add("\x00")
	f.Add("anne@openfga")
	f.Add("*")
	f.Add("user:*")
	f.Add("user:10")
	f.Add("github:org-iam#member")
	f.Add("josh:albert:doe")
	f.Add("group:*#member")
	f.Add("fo o:bar#baz")
	f.Add("👽🙀✌️")
	f.Add("👽:🙀🥸")
	f.Add("👽:🙀#🥸")

	f.Fuzz(func(t *testing.T, value string) {
		result := IsValidUser(value)

		require.Equal(t, result, IsValidUser(value), "failed idempotence: '%s' -- '%X'", value, value)
		require.Equal(t, value == Wildcard || userIDRegex.MatchString(value) || objectRegex.MatchString(value) || userSetRegex.MatchString(value), result, "failed accuracy: '%s' -- '%X'", value, value)
	})
}

func TestBuildObject(t *testing.T) {
	require.Equal(t, "document:1", BuildObject("document", "1"))
	require.Equal(t, ":", BuildObject("", ""))
}

func TestGetType(t *testing.T) {
	require.Equal(t, "document", GetType("document:1"))
	require.Empty(t, GetType("doc"))
	require.Empty(t, GetType(":"))
	require.Empty(t, GetType(""))
}

func TestToObjectRelationString(t *testing.T) {
	require.Equal(t, "document:1#viewer", ToObjectRelationString("document:1", "viewer"))
	require.Equal(t, "#viewer", ToObjectRelationString("", "viewer"))
	require.Equal(t, "#", ToObjectRelationString("", ""))
}

func TestTupleKeyToString(t *testing.T) {
	require.Equal(t, "document:1#viewer@group:fga#member", TupleKeyToString(NewTupleKey("document:1", "viewer", "group:fga#member")))
	require.Equal(t, "document:1#viewer@jon", TupleKeyToString(NewTupleKey("document:1", "viewer", "jon")))
	require.Equal(t, "document:1#viewer@user:bob", TupleKeyToString(NewTupleKey("document:1", "viewer", "user:bob")))
	require.Equal(t, "document:1#viewer@", TupleKeyToString(NewTupleKey("document:1", "viewer", "")))
	require.Equal(t, "document:1#@jon", TupleKeyToString(NewTupleKey("document:1", "", "jon")))
	require.Equal(t, "#viewer@jon", TupleKeyToString(NewTupleKey("", "viewer", "jon")))
	require.Equal(t, "#@", TupleKeyToString(NewTupleKey("", "", "")))
}

func TestTupleKeyWithConditionToString(t *testing.T) {
	require.Equal(t, "document:1#viewer@group:fga#member (condition condX)",
		TupleKeyWithConditionToString(NewTupleKeyWithCondition("document:1", "viewer", "group:fga#member", "condX", nil)))
	require.Equal(t, "document:1#viewer@user:maria (condition condX)",
		TupleKeyWithConditionToString(NewTupleKeyWithCondition("document:1", "viewer", "user:maria", "condX", nil)))
	require.Equal(t, "document:1#viewer@user:* (condition condX)",
		TupleKeyWithConditionToString(NewTupleKeyWithCondition("document:1", "viewer", "user:*", "condX", nil)))
	require.Equal(t, "document:1#viewer@user:*",
		TupleKeyWithConditionToString(NewTupleKey("document:1", "viewer", "user:*")))
}

func TestIsWildcard(t *testing.T) {
	require.True(t, IsWildcard("*"))
	require.True(t, IsWildcard("user:*"))
	require.False(t, IsWildcard("user:jon"))
	require.False(t, IsWildcard("jon"))
}

func TestIsTypedWildcard(t *testing.T) {
	require.False(t, IsTypedWildcard("*"))
	require.True(t, IsTypedWildcard("user:*"))
	require.False(t, IsTypedWildcard("user:jon"))
	require.False(t, IsTypedWildcard("jon"))
}

func TestGetUsertypeFromUser(t *testing.T) {
	for _, tc := range []struct {
		name string
		want UserType
	}{
		{
			name: "anne@openfga",
			want: User,
		},
		{
			name: "user:10",
			want: User,
		},
		{
			name: "*",
			want: UserSet,
		},
		{
			name: "user:*",
			want: UserSet,
		},
		{
			name: "github:org-iam#member",
			want: UserSet,
		},
		{
			name: "github|jon.allie@openfga",
			want: User,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := GetUserTypeFromUser(tc.name)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestGetObjectRelationAsString(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input *openfgav1.ObjectRelation
		want  string
	}{
		{
			name: "object_and_relation",
			input: &openfgav1.ObjectRelation{
				Object:   "team:fga",
				Relation: "member",
			},
			want: "team:fga#member",
		},
		{
			name: "just_object",
			input: &openfgav1.ObjectRelation{
				Object: "team:fga",
			},
			want: "team:fga",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := GetObjectRelationAsString(tc.input)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestFromUserProto(t *testing.T) {
	for _, tc := range []struct {
		name     string
		input    *openfgav1.User
		expected string
	}{
		{
			name: "user_with_id",
			input: &openfgav1.User{
				User: &openfgav1.User_Object{
					Object: &openfgav1.Object{
						Type: "user",
						Id:   "id-123",
					},
				},
			},
			expected: "user:id-123",
		},
		{
			name: "user_with_id_and_relation",
			input: &openfgav1.User{
				User: &openfgav1.User_Userset{
					Userset: &openfgav1.UsersetUser{
						Type:     "user",
						Id:       "id-123",
						Relation: "member",
					},
				},
			},
			expected: "user:id-123#member",
		},
		{
			name: "user_with_wildcard",
			input: &openfgav1.User{
				User: &openfgav1.User_Wildcard{
					Wildcard: &openfgav1.TypedWildcard{
						Type: "user",
					},
				},
			},
			expected: "user:*",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			actual := UserProtoToString(tc.input)
			require.Equal(t, tc.expected, actual)
		})
	}
}

func TestToUserProto(t *testing.T) {
	for _, tc := range []struct {
		name     string
		input    string
		expected *openfgav1.User
	}{
		{
			name:  "user_with_id",
			input: "user:id-123",
			expected: &openfgav1.User{
				User: &openfgav1.User_Object{
					Object: &openfgav1.Object{
						Type: "user",
						Id:   "id-123",
					},
				},
			},
		},
		{
			name:  "user_with_id_and_relation",
			input: "user:id-123#member",
			expected: &openfgav1.User{
				User: &openfgav1.User_Userset{
					Userset: &openfgav1.UsersetUser{
						Type:     "user",
						Id:       "id-123",
						Relation: "member",
					},
				},
			},
		},
		{
			name:  "user_with_wildcard",
			input: "user:*",
			expected: &openfgav1.User{
				User: &openfgav1.User_Wildcard{
					Wildcard: &openfgav1.TypedWildcard{
						Type: "user",
					},
				},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			actual := StringToUserProto(tc.input)
			require.Equal(t, tc.expected, actual)
		})
	}
}

func TestTypedPublicWildcard(t *testing.T) {
	require.Equal(t, "user:*", TypedPublicWildcard("user"))
	require.Equal(t, "group:*", TypedPublicWildcard("group"))
	require.Equal(t, ":*", TypedPublicWildcard("")) // Does not panic
}

func TestParseTupleString(t *testing.T) {
	tests := []struct {
		name        string
		str         string
		tuple       *openfgav1.TupleKey
		expectedErr bool
	}{
		{
			name:  "well_formed_user_object",
			str:   "document:1#viewer@user:jon",
			tuple: NewTupleKey("document:1", "viewer", "user:jon"),
		},
		{
			name:  "well_formed_user_userset",
			str:   "document:1#viewer@group:eng#member",
			tuple: NewTupleKey("document:1", "viewer", "group:eng#member"),
		},
		{
			name:  "well_formed_user_wildcard",
			str:   "document:1#viewer@user:*",
			tuple: NewTupleKey("document:1", "viewer", "user:*"),
		},
		{
			name:        "missing_user_field",
			str:         "document:1#viewer",
			expectedErr: true,
		},
		{
			name:        "missing_relation_separator",
			str:         "document:1viewer@user:jon",
			expectedErr: true,
		},
		{
			name:        "missing_object_id",
			str:         "document#viewer@user:jon",
			expectedErr: true,
		},
		{
			name:        "malformed_object_type",
			str:         "docu#ment:1#viewer@user:jon",
			expectedErr: true,
		},
		{
			name:        "malformed_object_id",
			str:         "document:#1#viewer@user:jon",
			expectedErr: true,
		},
		{
			name:        "malformed_relation",
			str:         "document:1#vie:wer@user:jon",
			expectedErr: true,
		},
		{
			name:        "malformed_user_type",
			str:         "document:1#viewer@use#r:jon",
			expectedErr: true,
		},
		{
			name:        "malformed_user_userset",
			str:         "document:1#viewer@group:e:eng#member",
			expectedErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tuple, err := ParseTupleString(test.str)
			require.Equal(t, test.expectedErr, err != nil)

			if !test.expectedErr {
				require.NotNil(t, tuple)
				require.Equal(t, test.tuple, tuple)
			}
		})
	}
}

func TestFromUserParts(t *testing.T) {
	require.Equal(t, "jon", FromUserParts("", "jon", ""))
	require.Equal(t, "user:jon", FromUserParts("user", "jon", ""))
	require.Equal(t, "user:*", FromUserParts("user", "*", ""))
	require.Equal(t, "group:eng#member", FromUserParts("group", "eng", "member"))
}

func TestToUserParts(t *testing.T) {
	userObjectType, userObjectID, userRelation := ToUserParts("jon")
	require.Empty(t, userObjectType)
	require.Equal(t, "jon", userObjectID)
	require.Empty(t, userRelation)

	userObjectType, userObjectID, userRelation = ToUserParts("user:jon")
	require.Equal(t, "user", userObjectType)
	require.Equal(t, "jon", userObjectID)
	require.Empty(t, userRelation)

	userObjectType, userObjectID, userRelation = ToUserParts("user:*")
	require.Equal(t, "user", userObjectType)
	require.Equal(t, "*", userObjectID)
	require.Empty(t, userRelation)

	userObjectType, userObjectID, userRelation = ToUserParts("group:eng#member")
	require.Equal(t, "group", userObjectType)
	require.Equal(t, "eng", userObjectID)
	require.Equal(t, "member", userRelation)
}

func TestToUserPartsFromObjectRelation(t *testing.T) {
	userObjectType, userObjectID, userRelation := ToUserPartsFromObjectRelation(&openfgav1.ObjectRelation{Object: "group:eng", Relation: "member"})
	require.Equal(t, "group", userObjectType)
	require.Equal(t, "eng", userObjectID)
	require.Equal(t, "member", userRelation)

	userObjectType, userObjectID, userRelation = ToUserPartsFromObjectRelation(&openfgav1.ObjectRelation{Object: "user:*"})
	require.Equal(t, "user", userObjectType)
	require.Equal(t, "*", userObjectID)
	require.Empty(t, userRelation)
}

func TestIsSelfDefining(t *testing.T) {
	testCases := map[string]struct {
		tuples       []string
		selfDefining bool
	}{
		`true`: {
			selfDefining: true,
			tuples: []string{
				"group:1#member@group:1#member",
			},
		},
		`false`: {
			selfDefining: false,
			tuples: []string{
				"group:2#member@group:1#member",
				"group:1#member@group:2#member",
				"document:1#member@group:1#member",
				"group:1#member@document:1#member",
				"group:1#member@group:1#viewer",
			},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			for _, tuple := range tc.tuples {
				tupleKey := MustParseTupleString(tuple)
				require.Equal(t, tc.selfDefining, IsSelfDefining(tupleKey), tupleKey)
			}
		})
	}
}

func TestConditionContextsEqual(t *testing.T) {
	testCases := map[string]struct {
		a, b *structpb.Struct
		want bool
	}{
		`both_nil`: {
			want: true,
		},
		`nil_and_empty`: {
			a:    nil,
			b:    &structpb.Struct{},
			want: true,
		},
		`both_empty`: {
			a:    &structpb.Struct{},
			b:    &structpb.Struct{},
			want: true,
		},
		`empty_and_non_empty`: {
			a:    &structpb.Struct{},
			b:    MustNewStruct(map[string]any{"param1": "ok"}),
			want: false,
		},
		`nil_and_non_empty`: {
			a:    nil,
			b:    MustNewStruct(map[string]any{"param1": "ok"}),
			want: false,
		},
		`equal_non_empty`: {
			a:    MustNewStruct(map[string]any{"param1": "ok"}),
			b:    MustNewStruct(map[string]any{"param1": "ok"}),
			want: true,
		},
		`different_non_empty`: {
			a:    MustNewStruct(map[string]any{"param1": "ok"}),
			b:    MustNewStruct(map[string]any{"param1": "bad"}),
			want: false,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, ConditionContextsEqual(tc.a, tc.b))
		})
	}
}

func TestRelationshipConditionsEqual(t *testing.T) {
	testCases := map[string]struct {
		a, b *openfgav1.RelationshipCondition
		want bool
	}{
		`both_nil`: {
			want: true,
		},
		`nil_and_conditioned`: {
			a:    nil,
			b:    &openfgav1.RelationshipCondition{Name: "condition1"},
			want: false,
		},
		`same_name_without_context`: {
			a:    &openfgav1.RelationshipCondition{Name: "condition1"},
			b:    &openfgav1.RelationshipCondition{Name: "condition1"},
			want: true,
		},
		`same_name_nil_and_empty_context`: {
			a:    &openfgav1.RelationshipCondition{Name: "condition1"},
			b:    &openfgav1.RelationshipCondition{Name: "condition1", Context: &structpb.Struct{}},
			want: true,
		},
		`same_name_nil_and_non_empty_context`: {
			a:    &openfgav1.RelationshipCondition{Name: "condition1"},
			b:    &openfgav1.RelationshipCondition{Name: "condition1", Context: MustNewStruct(map[string]any{"param1": "ok"})},
			want: false,
		},
		`same_name_equal_context`: {
			a:    &openfgav1.RelationshipCondition{Name: "condition1", Context: MustNewStruct(map[string]any{"param1": "ok"})},
			b:    &openfgav1.RelationshipCondition{Name: "condition1", Context: MustNewStruct(map[string]any{"param1": "ok"})},
			want: true,
		},
		`same_name_different_context`: {
			a:    &openfgav1.RelationshipCondition{Name: "condition1", Context: MustNewStruct(map[string]any{"param1": "ok"})},
			b:    &openfgav1.RelationshipCondition{Name: "condition1", Context: MustNewStruct(map[string]any{"param1": "bad"})},
			want: false,
		},
		`different_name_same_context`: {
			a:    &openfgav1.RelationshipCondition{Name: "condition1", Context: MustNewStruct(map[string]any{"param1": "ok"})},
			b:    &openfgav1.RelationshipCondition{Name: "condition2", Context: MustNewStruct(map[string]any{"param1": "ok"})},
			want: false,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, RelationshipConditionsEqual(tc.a, tc.b))
		})
	}
}

func TestUsersetMatchesTypeAndRelation(t *testing.T) {
	testCases := map[string]struct {
		inputs  [][]string // userset, relation, type
		matches bool
	}{
		`true`: {
			matches: true,
			inputs: [][]string{
				{"group:1#member", "member", "group"},
			},
		},
		`false`: {
			matches: false,
			inputs: [][]string{
				{"group:1#member", "unknown", "group"},
				{"group:1#member", "member", "unknown"},
			},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			for _, input := range tc.inputs {
				actual := UsersetMatchTypeAndRelation(input[0], input[1], input[2])
				require.Equal(t, tc.matches, actual, input)
			}
		})
	}
}
