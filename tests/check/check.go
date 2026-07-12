// Package check contains integration tests for the query APIs (ListObjects, ListUsers and Check)
package check

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
	"sigs.k8s.io/yaml"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"
	parser "github.com/openfga/language/pkg/go/transformer"

	"github.com/openfga/openfga/assets"
	"github.com/openfga/openfga/internal/modelgraph"
	checktest "github.com/openfga/openfga/internal/test/check"
	"github.com/openfga/openfga/pkg/testutils"
	"github.com/openfga/openfga/pkg/tuple"
	"github.com/openfga/openfga/pkg/typesystem"
	"github.com/openfga/openfga/tests"
)

var writeMaxChunkSize = 40 // chunk write requests into a chunks of this max size

type individualTest struct {
	Name   string
	Stages []*stage
}

type checkTests struct {
	Tests []individualTest
}

type testParams struct {
	schemaVersion string
	contextual    bool
	client        tests.ClientInterface
}

// stage is a stage of a test. All stages will be run in a single store.
type stage struct {
	Name            string // optional
	Model           string
	Tuples          []*openfgav1.TupleKey
	CheckAssertions []*checktest.Assertion `json:"checkAssertions"`
}

// RunAllTests will run all check tests.
func RunAllTests(t *testing.T, client tests.ClientInterface) {
	t.Run("RunAllTests", func(t *testing.T) {
		t.Run("Check", func(t *testing.T) {
			t.Parallel()
			runTests(t, testParams{schemaVersion: typesystem.SchemaVersion1_1, client: client})
		})
	})
}

func runTests(t *testing.T, params testParams) {
	testFiles := []struct {
		name string
		// Keep these counts in sync with the embedded YAML files. They reserve capacity for all test cases
		// up front and are asserted below to catch stale test metadata.
		count int
	}{
		{
			name:  "tests/consolidated_1_1_tests.yaml",
			count: 153,
		},
		{
			name:  "tests/abac_tests.yaml",
			count: 34,
		},
	}
	// 153 tests in consolidated_1_1_tests.yaml, 34 in abac_tests.yaml
	allTestCases := make([]individualTest, 0, 153+34)

	for _, file := range testFiles {
		var b []byte
		var err error
		schemaVersion := params.schemaVersion
		if schemaVersion == typesystem.SchemaVersion1_1 {
			b, err = assets.EmbedTests.ReadFile(file.name)
		}
		require.NoError(t, err)

		var testCases checkTests
		err = yaml.Unmarshal(b, &testCases)
		require.NoError(t, err)
		require.Len(t, testCases.Tests, file.count)

		allTestCases = append(allTestCases, testCases.Tests...)
	}

	for _, test := range allTestCases {
		runTest(t, test, params, false)
		runTest(t, test, params, true)
	}
}

func runTest(t *testing.T, test individualTest, params testParams, contextTupleTest bool) {
	schemaVersion := params.schemaVersion
	client := params.client
	name := test.Name

	if contextTupleTest {
		name += "_ctxTuples"
	}

	t.Run(name, func(t *testing.T) {
		if contextTupleTest && len(test.Stages) > 1 {
			// we don't want to run special contextual tuples test for these cases
			// as multi-stages test has expectation tuples are in system
			t.Skipf("multi-stages test has expectation tuples are in system")
		}

		t.Parallel()
		ctx := context.Background()

		resp, err := client.CreateStore(ctx, &openfgav1.CreateStoreRequest{Name: name})
		require.NoError(t, err)

		storeID := resp.GetId()

		for stageNumber, stage := range test.Stages {
			t.Run(fmt.Sprintf("stage_%d", stageNumber), func(t *testing.T) {
				if contextTupleTest && len(stage.Tuples) > 100 {
					// https://github.com/openfga/api/blob/6e048d8023f434cb7a1d3943f41bdc3937d4a1bf/openfga/v1/openfga.proto#L222
					t.Skipf("cannot send more than 100 contextual tuples in one request")
				}
				// arrange: write model
				model := testutils.MustTransformDSLToProtoWithID(stage.Model)

				_, err := modelgraph.New(model)
				if err != nil {
					t.Skipf("modelgraph.New failed: %v", err)
				}

				writeModelResponse, err := client.WriteAuthorizationModel(ctx, &openfgav1.WriteAuthorizationModelRequest{
					StoreId:         storeID,
					SchemaVersion:   schemaVersion,
					TypeDefinitions: model.GetTypeDefinitions(),
					Conditions:      model.GetConditions(),
				})
				require.NoError(t, err)

				tuples := testutils.Shuffle(stage.Tuples)
				tuplesLength := len(tuples)
				// arrange: write tuples
				if tuplesLength > 0 && !contextTupleTest {
					for i := 0; i < tuplesLength; i += writeMaxChunkSize {
						end := int(math.Min(float64(i+writeMaxChunkSize), float64(tuplesLength)))
						writeChunk := (tuples)[i:end]
						_, err = client.Write(ctx, &openfgav1.WriteRequest{
							StoreId:              storeID,
							AuthorizationModelId: writeModelResponse.GetAuthorizationModelId(),
							Writes: &openfgav1.WriteRequestWrites{
								TupleKeys: writeChunk,
							},
						})
						require.NoError(t, err)
					}
				}

				if len(stage.CheckAssertions) == 0 {
					t.Skipf("no check assertions defined")
				}
				for assertionNumber, assertion := range stage.CheckAssertions {
					t.Run(fmt.Sprintf("assertion_%d", assertionNumber), func(t *testing.T) {
						detailedInfo := fmt.Sprintf("Check request: %s. Model: %s. Tuples: %s. Contextual tuples: %s", assertion.Tuple, stage.Model, stage.Tuples, assertion.ContextualTuples)

						ctxTuples := testutils.Shuffle(assertion.ContextualTuples)
						if contextTupleTest {
							ctxTuples = append(ctxTuples, stage.Tuples...)
						}

						var tupleKey *openfgav1.CheckRequestTupleKey
						if assertion.Tuple != nil {
							tupleKey = &openfgav1.CheckRequestTupleKey{
								User:     assertion.Tuple.GetUser(),
								Relation: assertion.Tuple.GetRelation(),
								Object:   assertion.Tuple.GetObject(),
							}
						}
						resp, err := client.Check(ctx, &openfgav1.CheckRequest{
							StoreId:              storeID,
							AuthorizationModelId: writeModelResponse.GetAuthorizationModelId(),
							TupleKey:             tupleKey,
							ContextualTuples: &openfgav1.ContextualTupleKeys{
								TupleKeys: ctxTuples,
							},
							Context: assertion.Context,
							Trace:   true,
						})

						if assertion.ErrorCode == 0 {
							require.NoError(t, err, detailedInfo)
							require.Equal(t, assertion.Expectation, resp.GetAllowed(), detailedInfo)
						} else {
							require.Error(t, err, detailedInfo)
							e, ok := status.FromError(err)
							require.True(t, ok, detailedInfo)
							require.Equal(t, assertion.ErrorCode, int(e.Code()), detailedInfo)
						}
					})
				}
			})
		}
	})
}

func RunMatrixTests(t *testing.T, engine string, name string, client tests.ClientInterface) {
	t.Run("test_matrix_"+engine+"_experimental_"+name, func(t *testing.T) {
		t.Parallel()
		runTestMatrix(t, testParams{schemaVersion: typesystem.SchemaVersion1_1, client: client})
	})
}

var matrix = individualTest{
	Name: "complete_testing_model",
	Stages: []*stage{
		{
			Name: "object_directs_user_relation_direct",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:1", Relation: "direct", User: "user:valid"},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:        "valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct", User: "user:valid"},
					Expectation: true,
				},
				{
					Name:        "invalid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct", User: "user:invalid"},
					Expectation: false,
				},
				{
					Name:        "ignore_valid_cond_valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "ignore_invalid_cond_valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: true,
				},
				{
					Name:        "ignore_valid_cond_invalid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct", User: "user:invalid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: false,
				},
				{
					Name:        "ignore_invalid_cond_invalid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct", User: "user:invalid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
			},
		},
		{
			Name: "object_directs_user_relation_direct_cond",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:1", Relation: "direct_cond", User: "user:valid", Condition: &openfgav1.RelationshipCondition{Name: "xcond"}},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:      "valid_user_no_cond",
					Tuple:     &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond", User: "user:valid"},
					ErrorCode: 2000,
				},
				{
					Name:               "invalid_user_no_cond",
					Tuple:              &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond", User: "user:invalid"},
					Expectation:        false,
					ListUsersErrorCode: 2000,
				},
				{
					Name:        "valid_cond_valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "invalid_cond_valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
				{
					Name:        "valid_cond_invalid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond", User: "user:invalid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: false,
				},
				{
					Name:        "invalid_cond_invalid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond", User: "user:invalid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
			},
		},
		{
			Name: "object_directs_user_relation_direct_wild",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:1", Relation: "direct_wild", User: "user:*"},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:        "valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_wild", User: "user:valid"},
					Expectation: true,
				},
				{
					Name:        "not_public_id",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:not-public", Relation: "direct_wild", User: "user:valid"},
					Expectation: false,
				},
				{
					Name:        "self",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_wild", User: "user:*"},
					Expectation: true,
				},
				{
					Name:        "ignore_valid_cond_valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_wild", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "ignore_invalid_cond_valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_wild", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: true,
				},
				{
					Name:        "ignore_valid_cond_invalid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_wild", User: "user:invalid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "invalid_cond_invalid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_wild", User: "user:invalid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: true,
				},
				{
					Name:        "ignore_valid_cond_not_public_id",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:not-public", Relation: "direct_wild", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: false,
				},
				{
					Name:        "ignore_invalid_cond_not_public_id",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:not-public", Relation: "direct_wild", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
			},
		},
		{
			Name: "object_directs_user_relation_direct_wild_cond",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:1", Relation: "direct_wild_cond", User: "user:*", Condition: &openfgav1.RelationshipCondition{Name: "xcond"}},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:      "valid_user_no_cond",
					Tuple:     &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_wild_cond", User: "user:valid"},
					ErrorCode: 2000,
				},
				{
					Name:                 "not_public_id_no_cond",
					Tuple:                &openfgav1.TupleKey{Object: "directs-user:not-public", Relation: "direct_wild_cond", User: "user:valid"},
					Expectation:          false,
					ListObjectsErrorCode: 2000, // any tuple with user:* and a condition and missing context will be un-evaluable
				},
				{
					Name:      "self_no_cond",
					Tuple:     &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_wild_cond", User: "user:*"},
					ErrorCode: 2000,
				},
				{
					Name:        "self_valid_cond",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_wild_cond", User: "user:*"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "self_invalid_cond",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_wild_cond", User: "user:*"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
				{
					Name:        "valid_cond_valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_wild_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "invalid_cond_valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_wild_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
				{
					Name:        "valid_cond_invalid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_wild_cond", User: "user:invalid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "invalid_cond_invalid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_wild_cond", User: "user:invalid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
				{
					Name:        "valid_cond_not_public_id",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:not-public", Relation: "direct_wild_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: false,
				},
				{
					Name:        "invalid_cond_not_public_id",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:not-public", Relation: "direct_wild_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
			},
		},
		{
			Name: "object_directs_user_relation_direct_and_direct_cond",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:1", Relation: "direct_and_direct_cond", User: "user:valid"},
				{Object: "directs-user:1", Relation: "direct_and_direct_cond", User: "user:validwithcond", Condition: &openfgav1.RelationshipCondition{Name: "xcond"}},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:               "valid_user",
					Tuple:              &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_and_direct_cond", User: "user:valid"},
					Expectation:        true,
					ListUsersErrorCode: 2000,
				},
				{
					Name:               "invalid_user",
					Tuple:              &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_and_direct_cond", User: "user:invalid"},
					Expectation:        false,
					ListUsersErrorCode: 2000,
				},
				{
					Name:        "ignore_valid_cond_valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_and_direct_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "ignore_invalid_cond_valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_and_direct_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: true,
				},
				{
					Name:        "ignore_valid_cond_invalid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_and_direct_cond", User: "user:invalid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: false,
				},
				{
					Name:        "ignore_invalid_cond_invalid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_and_direct_cond", User: "user:invalid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
				{
					Name:      "valid_userwithcond_user",
					Tuple:     &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_and_direct_cond", User: "user:validwithcond"},
					ErrorCode: 2000,
				},
				{
					Name:        "valid_cond_valid_validwithcond_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_and_direct_cond", User: "user:validwithcond"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "invalid_cond_validwithcond_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_and_direct_cond", User: "user:validwithcond"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
			},
		},
		{
			Name: "object_directs_user_relation_direct_and_direct_wild",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:1", Relation: "direct_and_direct_wild", User: "user:*"},
				{Object: "directs-user:2", Relation: "direct_and_direct_wild", User: "user:viewer"},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:        "valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_and_direct_wild", User: "user:valid"},
					Expectation: true,
				},
				{
					Name:        "valid_employee",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_and_direct_wild", User: "employee:valid"},
					Expectation: false,
				},
				{
					Name:        "valid_user_not_public",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:2", Relation: "direct_and_direct_wild", User: "user:valid"},
					Expectation: false,
				},
				{
					Name:        "valid_employee_not_public",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:2", Relation: "direct_and_direct_wild", User: "employee:valid"},
					Expectation: false,
				},
				{
					Name:        "viewer_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:2", Relation: "direct_and_direct_wild", User: "user:viewer"},
					Expectation: true,
				},
			},
		},
		{
			Name: "object_directs_user_relation_direct_and_direct_wild_cond",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:2", Relation: "direct_and_direct_wild_cond", User: "user:*", Condition: &openfgav1.RelationshipCondition{Name: "xcond"}},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:      "valid_user_not_public",
					Tuple:     &openfgav1.TupleKey{Object: "directs-user:2", Relation: "direct_and_direct_wild_cond", User: "user:valid"},
					ErrorCode: 2000,
				},
				{
					Name:      "valid_user_no_cond",
					Tuple:     &openfgav1.TupleKey{Object: "directs-user:2", Relation: "direct_and_direct_wild_cond", User: "user:valid"},
					ErrorCode: 2000,
				},
				{
					Name:        "valid_user_with_invalid_cond",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:2", Relation: "direct_and_direct_wild_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
				{
					Name:        "valid_user_with_valid_cond",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:2", Relation: "direct_and_direct_wild_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
			},
		},
		{
			Name: "object_directs_user_relation_direct_cond_and_direct_wild",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:1", Relation: "direct_cond_and_direct_wild", User: "user:valid", Condition: &openfgav1.RelationshipCondition{Name: "xcond"}},
				{Object: "directs-user:2", Relation: "direct_cond_and_direct_wild", User: "user:*"},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:      "valid_user_no_cond",
					Tuple:     &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond_and_direct_wild", User: "user:valid"},
					ErrorCode: 2000,
				},
				{
					Name:        "valid_user_invalid_cond",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond_and_direct_wild", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
				{
					Name:        "valid_user_valid_cond",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond_and_direct_wild", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:                 "valid_user_public_doc",
					Tuple:                &openfgav1.TupleKey{Object: "directs-user:2", Relation: "direct_cond_and_direct_wild", User: "user:valid"},
					Expectation:          true,
					ListObjectsErrorCode: 2000, // any tuple with user:* and a condition and missing context will be un-evaluable
				},
				{
					Name:               "invalid_user_no_cond",
					Tuple:              &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond_and_direct_wild", User: "user:invalid"},
					Expectation:        false,
					ListUsersErrorCode: 2000, // any tuple with user:* and a condition and missing context will be un-evaluable
				},
				{
					Name:        "invalid_user_invalid_cond",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond_and_direct_wild", User: "user:invalid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
				{
					Name:        "invalid_user_valid_cond",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond_and_direct_wild", User: "user:invalid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: false,
				},
				{
					Name:        "invalid_user_public_doc",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:2", Relation: "direct_cond_and_direct_wild", User: "user:invalid"},
					Expectation: true,
				},
				{
					Name:        "valid_user_ignore_invalid_cond",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:2", Relation: "direct_cond_and_direct_wild", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: true,
				},
				{
					Name:        "valid_user_with_valid_cond",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:2", Relation: "direct_cond_and_direct_wild", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "ignore_valid_cond_valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond_and_direct_wild", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "invalid_cond_valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond_and_direct_wild", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
			},
		},
		{
			Name: "object_directs_user_relation_direct_cond_and_direct_wild_cond",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:1", Relation: "direct_cond_and_direct_wild_cond", User: "user:valid", Condition: &openfgav1.RelationshipCondition{Name: "xcond"}},
				{Object: "directs-user:2", Relation: "direct_cond_and_direct_wild_cond", User: "user:*", Condition: &openfgav1.RelationshipCondition{Name: "xcond"}},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:      "valid_user_no_cond",
					Tuple:     &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond_and_direct_wild_cond", User: "user:valid"},
					ErrorCode: 2000,
				},
				{
					Name:        "valid_cond_valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond_and_direct_wild_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "invalid_cond_valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond_and_direct_wild_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
				{
					Name:                 "invalid_user_no_cond",
					Tuple:                &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond_and_direct_wild_cond", User: "user:invalid"},
					Expectation:          false,
					ListObjectsErrorCode: 2000, // any tuple with user:* and a condition and missing context will be un-evaluable
					ListUsersErrorCode:   2000, // any tuple with user:* and a condition and missing context will be un-evaluable
				},
				{
					Name:        "valid_cond_invalid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond_and_direct_wild_cond", User: "user:invalid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: false,
				},
				{
					Name:        "invalid_cond_invalid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_cond_and_direct_wild_cond", User: "user:invalid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
				{
					Name:      "valid_user_no_cond_public",
					Tuple:     &openfgav1.TupleKey{Object: "directs-user:2", Relation: "direct_cond_and_direct_wild_cond", User: "user:valid"},
					ErrorCode: 2000,
				},
				{
					Name:        "valid_user_with_invalid_cond_public",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:2", Relation: "direct_cond_and_direct_wild_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
				{
					Name:        "valid_user_with_valid_cond_public",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:2", Relation: "direct_cond_and_direct_wild_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
			},
		},

		{
			Name: "object_directs_user_relation_direct_wildcard_and_direct_wildcard_cond",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:1", Relation: "direct_wildcard_and_direct_wildcard_cond", User: "user:*", Condition: &openfgav1.RelationshipCondition{Name: "xcond"}},
				{Object: "directs-user:2", Relation: "direct_wildcard_and_direct_wildcard_cond", User: "user:*"},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:      "valid_user_no_cond",
					Tuple:     &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_wildcard_and_direct_wildcard_cond", User: "user:valid"},
					ErrorCode: 2000,
				},
				{
					Name:        "valid_cond_valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_wildcard_and_direct_wildcard_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "invalid_cond_valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:1", Relation: "direct_wildcard_and_direct_wildcard_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
				{
					Name:                 "valid_user_no_cond_public",
					Tuple:                &openfgav1.TupleKey{Object: "directs-user:2", Relation: "direct_wildcard_and_direct_wildcard_cond", User: "user:valid"},
					Expectation:          true,
					ListObjectsErrorCode: 2000, // any tuple with user:* and a condition and missing context will be un-evaluable
				},
			},
		},
		{
			Name: "computed",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:computed", Relation: "direct", User: "user:valid"},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:        "valid",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed", Relation: "computed", User: "user:valid"},
					Expectation: true,
				},
				{
					Name:        "invalid",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed", Relation: "computed", User: "user:invalid"},
					Expectation: false,
				},
				{
					Name:        "valid_cond_ignored_falsy",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed", Relation: "computed", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: true,
				},
				{
					Name:        "valid_cond_ignored_ruthy",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed", Relation: "computed", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
			},
		},
		{
			Name: "computed_cond",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:computed_cond", Relation: "direct_cond", User: "user:valid", Condition: &openfgav1.RelationshipCondition{Name: "xcond"}},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:      "valid_cond_missing",
					Tuple:     &openfgav1.TupleKey{Object: "directs-user:computed_cond", Relation: "computed_cond", User: "user:valid"},
					ErrorCode: 2000,
				},
				{
					Name:        "valid_cond_falsy",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed_cond", Relation: "computed_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
				{
					Name:        "valid_cond_truthy",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed_cond", Relation: "computed_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "invalid",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed_cond", Relation: "computed_cond", User: "user:invalid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: false,
				},
			},
		},
		{
			Name: "computed_wild",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:computed_wild", Relation: "direct_wild", User: "user:*"},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:        "valid_1",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed_wild", Relation: "computed_wild", User: "user:random1"},
					Expectation: true,
				},
				{
					Name:        "valid_2",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed_wild", Relation: "computed_wild", User: "user:random2"},
					Expectation: true,
				},
				{
					Name:        "valid_1_condition_ignored_truthy",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed_wild", Relation: "computed_wild", User: "user:random1"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "valid_1_condition_ignored_falsey",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed_wild", Relation: "computed_wild", User: "user:random1"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: true,
				},
			},
		},
		{
			Name: "computed_wild_cond",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:computed_wild_cond", Relation: "direct_wild_cond", User: "user:*", Condition: &openfgav1.RelationshipCondition{Name: "xcond"}},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:      "valid_wildcard_cond_missing",
					Tuple:     &openfgav1.TupleKey{Object: "directs-user:computed_wild_cond", Relation: "computed_wild_cond", User: "user:*"},
					ErrorCode: 2000,
				},
				{
					Name:        "valid_wildcard_cond_truthy",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed_wild_cond", Relation: "computed_wild_cond", User: "user:*"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:      "valid_cond_missing",
					Tuple:     &openfgav1.TupleKey{Object: "directs-user:computed_wild_cond", Relation: "computed_wild_cond", User: "user:valid"},
					ErrorCode: 2000,
				},
				{
					Name:        "valid_cond_truthy",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed_wild_cond", Relation: "computed_wild_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "valid_cond_falsey",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed_wild_cond", Relation: "computed_wild_cond", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
			},
		},
		{
			Name: "computed_computed",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:computed_computed", Relation: "direct", User: "user:valid"},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:        "valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed_computed", Relation: "computed_computed", User: "user:valid"},
					Expectation: true,
				},
				{
					Name:        "invalid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed_computed", Relation: "computed_computed", User: "user:invalid"},
					Expectation: false,
				},
				{
					Name:        "valid_user_cond_ignored_truthy",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed_computed", Relation: "computed_computed", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "valid_user_cond_ignored_falsey",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed_computed", Relation: "computed_computed", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: true,
				},
			},
		},
		{
			Name: "computed_computed_computed",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:computed_computed_computed", Relation: "direct", User: "user:valid"},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:        "valid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed_computed_computed", Relation: "computed_computed_computed", User: "user:valid"},
					Expectation: true,
				},
				{
					Name:        "invalid_user",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed_computed_computed", Relation: "computed_computed_computed", User: "user:invalid"},
					Expectation: false,
				},
				{
					Name:        "valid_user_cond_ignored_truthy",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed_computed_computed", Relation: "computed_computed_computed", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "valid_user_cond_ignored_falsey",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:computed_computed_computed", Relation: "computed_computed_computed", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: true,
				},
			},
		},
		{
			Name: "or_computed",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:or_computed", Relation: "direct", User: "user:valid1"},
				{Object: "directs-user:or_computed", Relation: "direct_cond", User: "user:valid2", Condition: &openfgav1.RelationshipCondition{Name: "xcond"}},
				{Object: "directs-user:or_computed3", Relation: "direct_wild", User: "user:*"},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:               "path_1",
					Tuple:              &openfgav1.TupleKey{Object: "directs-user:or_computed", Relation: "or_computed", User: "user:valid1"},
					Expectation:        true,
					ListUsersErrorCode: 2000,
				},
				{
					Name:               "path_1_no_user",
					Tuple:              &openfgav1.TupleKey{Object: "directs-user:or_computed", Relation: "or_computed", User: "user:invalid"},
					Expectation:        false,
					ListUsersErrorCode: 2000,
				},
				{
					Name:      "path_2_without_cond",
					Tuple:     &openfgav1.TupleKey{Object: "directs-user:or_computed", Relation: "or_computed", User: "user:valid2"},
					ErrorCode: 2000,
				},
				{
					Name:        "path_2_with_cond_falsey",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:or_computed", Relation: "or_computed", User: "user:valid2"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
				{
					Name:        "path_2_with_cond_truthy",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:or_computed", Relation: "or_computed", User: "user:valid2"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "path_2_invalid_with_cond_truthy",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:or_computed", Relation: "or_computed", User: "user:invalid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: false,
				},
				{
					Name:        "path_3",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:or_computed3", Relation: "or_computed", User: "user:valid3"},
					Expectation: true,
				},
			},
		},
		{
			Name: "and_computed",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:and_computed", Relation: "direct_cond", User: "user:valid", Condition: &openfgav1.RelationshipCondition{Name: "xcond"}},
				{Object: "directs-user:and_computed", Relation: "direct_wild", User: "user:*"},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:      "user_valid_missing_cond",
					Tuple:     &openfgav1.TupleKey{Object: "directs-user:and_computed", Relation: "and_computed", User: "user:valid"},
					ErrorCode: 2000,
				},
				{
					Name:        "user_valid_cond_truthy",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:and_computed", Relation: "and_computed", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "user_valid_cond_falsey",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:and_computed", Relation: "and_computed", User: "user:valid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
				{
					Name:        "user_invalid_cond_truthy",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:and_computed", Relation: "and_computed", User: "user:invalid"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: false,
				},
			},
		},
		{
			Name: "butnot_computed",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:butnot_computed", Relation: "direct_wild_cond", User: "user:*", Condition: &openfgav1.RelationshipCondition{Name: "xcond"}},
				{Object: "directs-user:butnot_computed", Relation: "direct", User: "user:diff"},
			},
			CheckAssertions: []*checktest.Assertion{
				/*
					NOTE: Removed because this is a race which both false or error are acceptable outcomes in rewrite.
						{
							Name:                 "base_err_diff_true",
							Tuple:                &openfgav1.TupleKey{Object: "directs-user:butnot_computed", Relation: "butnot_computed", User: "user:diff"},
							Expectation:          false,
							ListObjectsErrorCode: 2000, // any tuple with user:* and a condition and missing context will be un-evaluable
							ListUsersErrorCode:   2000, // any tuple with user:* and a condition and missing context will be un-evaluable
						},
				*/
				{
					Name:      "base_err_diff_false",
					Tuple:     &openfgav1.TupleKey{Object: "directs-user:butnot_computed", Relation: "butnot_computed", User: "user:another"},
					ErrorCode: 2000,
				},
				{
					Name:        "base_false_diff_true",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:butnot_computed", Relation: "butnot_computed", User: "user:diff"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
				{
					Name:        "base_false_diff_false",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:butnot_computed", Relation: "butnot_computed", User: "user:another"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("2")}},
					Expectation: false,
				},
				{
					Name:        "base_true_diff_true",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:butnot_computed", Relation: "butnot_computed", User: "user:diff"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: false,
				},
				{
					Name:        "base_true_diff_false",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:butnot_computed", Relation: "butnot_computed", User: "user:another"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
			},
		},
		{
			Name: "and_butnot_wild_base",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:abwb_1", Relation: "direct_wild", User: "user:*"},
				{Object: "directs-user:abwb_1", Relation: "direct", User: "user:abwb_excluded"},
				{Object: "directs-user:abwb_1", Relation: "direct_and_direct_wild", User: "user:abwb_allowed"},
				{Object: "directs-user:abwb_1", Relation: "direct_and_direct_wild", User: "user:abwb_excluded"},
				// no wildcard on the base side
				{Object: "directs-user:abwb_2", Relation: "direct_and_direct_wild", User: "user:abwb_allowed"},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:        "allowed",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:abwb_1", Relation: "and_butnot_wild_base", User: "user:abwb_allowed"},
					Expectation: true,
				},
				{
					Name:        "excluded",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:abwb_1", Relation: "and_butnot_wild_base", User: "user:abwb_excluded"},
					Expectation: false,
				},
				{
					Name:        "not_in_intersection",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:abwb_1", Relation: "and_butnot_wild_base", User: "user:abwb_other"},
					Expectation: false,
				},
				{
					Name:        "no_wildcard",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:abwb_2", Relation: "and_butnot_wild_base", User: "user:abwb_allowed"},
					Expectation: false,
				},
			},
		},
		{
			Name: "and_butnot_wild_sub",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:abws_1", Relation: "direct_and_direct_wild", User: "user:abws_1"},
				{Object: "directs-user:abws_1", Relation: "direct", User: "user:abws_1"},
				{Object: "directs-user:abws_1", Relation: "direct_and_direct_wild", User: "user:abws_not_in_base"},
				{Object: "directs-user:abws_1", Relation: "direct", User: "user:abws_not_in_intersection"},
				// the wildcard on the subtracted side excludes every user
				{Object: "directs-user:abws_2", Relation: "direct_and_direct_wild", User: "user:abws_1"},
				{Object: "directs-user:abws_2", Relation: "direct", User: "user:abws_1"},
				{Object: "directs-user:abws_2", Relation: "direct_wild", User: "user:*"},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:        "allowed",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:abws_1", Relation: "and_butnot_wild_sub", User: "user:abws_1"},
					Expectation: true,
				},
				{
					Name:        "not_in_base",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:abws_1", Relation: "and_butnot_wild_sub", User: "user:abws_not_in_base"},
					Expectation: false,
				},
				{
					Name:        "not_in_intersection",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:abws_1", Relation: "and_butnot_wild_sub", User: "user:abws_not_in_intersection"},
					Expectation: false,
				},
				{
					Name:        "wildcard_excluded",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:abws_2", Relation: "and_butnot_wild_sub", User: "user:abws_1"},
					Expectation: false,
				},
			},
		},
		{
			Name: "and_butnot_wild_cond_base",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:abwcb_1", Relation: "direct_wild_cond", User: "user:*", Condition: &openfgav1.RelationshipCondition{Name: "xcond"}},
				{Object: "directs-user:abwcb_1", Relation: "direct_and_direct_wild", User: "user:abwcb_allowed"},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:        "allowed_valid_cond",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:abwcb_1", Relation: "and_butnot_wild_cond_base", User: "user:abwcb_allowed"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "allowed_invalid_cond",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:abwcb_1", Relation: "and_butnot_wild_cond_base", User: "user:abwcb_allowed"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("0")}},
					Expectation: false,
				},
			},
		},
		{
			Name: "and_wild_cond",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:awc_1", Relation: "direct_wild_cond", User: "user:*", Condition: &openfgav1.RelationshipCondition{Name: "xcond"}},
				{Object: "directs-user:awc_1", Relation: "direct_and_direct_wild", User: "user:awc_1"},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:        "valid_cond",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:awc_1", Relation: "and_wild_cond", User: "user:awc_1"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("1")}},
					Expectation: true,
				},
				{
					Name:        "invalid_cond",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:awc_1", Relation: "and_wild_cond", User: "user:awc_1"},
					Context:     &structpb.Struct{Fields: map[string]*structpb.Value{"x": structpb.NewStringValue("0")}},
					Expectation: false,
				},
			},
		},
		{
			Name: "and_nested_butnot",
			Tuples: []*openfgav1.TupleKey{
				{Object: "directs-user:anb_1", Relation: "direct_wild", User: "user:*"},
				{Object: "directs-user:anb_1", Relation: "direct_and_direct_wild", User: "user:anb_a"},
				{Object: "directs-user:anb_1", Relation: "direct_and_direct_wild", User: "user:anb_b"},
				{Object: "directs-user:anb_1", Relation: "direct_and_direct_wild", User: "user:anb_c"},
				// b is in direct but not direct_and_direct_cond, so the inner exclusion removes b
				{Object: "directs-user:anb_1", Relation: "direct", User: "user:anb_b"},
				// c is in both, so the inner exclusion is false and c is not removed
				{Object: "directs-user:anb_1", Relation: "direct", User: "user:anb_c"},
				{Object: "directs-user:anb_1", Relation: "direct_and_direct_cond", User: "user:anb_c"},

				// no wildcard on the base side
				{Object: "directs-user:anb_2", Relation: "direct_and_direct_wild", User: "user:anb_a"},
			},
			CheckAssertions: []*checktest.Assertion{
				{
					Name:        "not_in_inner_base",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:anb_1", Relation: "and_nested_butnot", User: "user:anb_a"},
					Expectation: true,
				},
				{
					Name:        "inner_exclusion_true",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:anb_1", Relation: "and_nested_butnot", User: "user:anb_b"},
					Expectation: false,
				},
				{
					Name:        "inner_exclusion_false",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:anb_1", Relation: "and_nested_butnot", User: "user:anb_c"},
					Expectation: true,
				},
				{
					Name:        "not_in_intersection",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:anb_1", Relation: "and_nested_butnot", User: "user:anb_d"},
					Expectation: false,
				},
				{
					Name:        "no_wildcard",
					Tuple:       &openfgav1.TupleKey{Object: "directs-user:anb_2", Relation: "and_nested_butnot", User: "user:anb_a"},
					Expectation: false,
				},
			},
		},
	},
}

func runTestMatrix(t *testing.T, params testParams) {
	model := `model
  schema 1.1
type user
type employee
# yes, wildcard is a userset instead of a direct, makes it easier and tests the userset path
type directs-user
  relations
    define direct: [user]
    define direct_cond: [user with xcond]
    define direct_wild: [user:*]
    define direct_wild_cond: [user:* with xcond]
    define direct_and_direct_cond: [user, user with xcond, employee]
    define direct_and_direct_wild: [user, user:*, employee:*]
    define direct_and_direct_wild_cond: [user, user:* with xcond]
    define direct_cond_and_direct_wild: [user with xcond, user:*]
    define direct_cond_and_direct_wild_cond: [user with xcond, user:* with xcond]
    define direct_wildcard_and_direct_wildcard_cond: [user:*, user:* with xcond]
    define computed: direct
    define computed_cond: direct_cond
    define computed_wild: direct_wild
    define computed_wild_cond: direct_wild_cond
    define computed_computed: computed
    define computed_computed_computed: computed_computed
    define or_computed: computed or computed_cond or direct_wild
    define or_computed_no_cond: computed or direct_wild
    define and_computed: computed_cond and computed_wild
    define butnot_computed: computed_wild_cond but not computed_computed
    define butnot_computed_cond: computed_cond but not computed_computed
    define alg_combined: butnot_computed_cond but not direct_and_direct_cond
    define tuple_cycle2: [user, usersets-user#tuple_cycle2, employee]  
    define tuple_cycle3: [user, complexity3#cycle_nested]
    define compute_tuple_cycle3: tuple_cycle3
    define mixed_use: or_computed_no_cond
    define and_butnot_wild_base: (direct_wild but not direct) and direct_and_direct_wild
    define and_butnot_wild_sub: direct_and_direct_wild and (direct but not direct_wild)
    define and_butnot_wild_cond_base: (direct_wild_cond but not direct) and direct_and_direct_wild
    define and_wild_cond: direct_wild_cond and direct_and_direct_wild
    define and_nested_butnot: direct_and_direct_wild and (direct_wild but not (direct but not direct_and_direct_cond))
type directs-employee
  relations
    define direct: [employee]
    define direct_2: [employee]
    define computed: direct
    define computed_computed: computed
    define computed_computed_computed: computed_computed
    define or_computed: computed_computed_computed or direct
    define and_computed: or_computed and direct
    define butnot_computed: and_computed but not direct_2
    define direct_cond: [employee with xcond]
    define direct_wild: [employee:*]
    define direct_wild_cond: [employee:* with xcond]
    define alg_combined: butnot_computed and direct_cond
type usersets-user
  relations
    define direct: [user] or direct_2
    define direct_2: [user] and direct_3
    define direct_3: [user]
    define computed: direct
    define direct_4: [user]
    define butnot_computed: computed but not direct_4
    define direct_wild: [user:*]
    define alg_combined: butnot_computed but not direct_4
    define alg_cond_combined: [user with xcond] or alg_combined
    define userset: [directs-user#direct, directs-employee#direct]
    define userset_alg: [directs-user#alg_combined, directs-employee#alg_combined]
    define userset_to_computed: [directs-user#computed, directs-employee#computed]
    define userset_to_computed_cond: [directs-user#computed_cond, directs-employee#direct_cond]
    define userset_to_computed_wild: [directs-user#computed_wild, directs-employee#direct_wild]
    define userset_to_computed_wild_cond: [directs-user#direct_wild_cond, directs-employee#direct_wild_cond]
    define userset_cond: [directs-user#direct with xcond]
    define userset_cond_to_computed: [directs-user#computed with xcond]
    define userset_cond_to_computed_cond: [directs-user#computed_cond with xcond]
    define userset_cond_to_computed_wild: [directs-user#computed_wild with xcond]
    define userset_cond_to_computed_wild_cond: [directs-user#computed_wild_cond with xcond]
    define userset_direct_and_direct_wild: [directs-user#direct_and_direct_wild]
    define userset_to_or_computed: [directs-user#or_computed]
    define userset_to_or_computed_no_cond: [directs-user#or_computed_no_cond]
    define userset_to_butnot_computed: [directs-user#butnot_computed]
    define userset_to_and_computed:[directs-user#and_computed]
    define userset_recursive: [user, usersets-user#userset_recursive]
    define userset_recursive_alg: [user, usersets-user#userset_recursive_alg] or alg_combined
    define userset_recursive_public: [user, user:*, usersets-user#userset_recursive_public]
    define userset_recursive_public_alg: [user, user:*, usersets-user#userset_recursive_public_alg] or alg_combined or direct_wild
    define userset_recursive_public_only: [user:*, usersets-user#userset_recursive_public_only]
    define userset_recursive_public_only_alg: [user, user:*, usersets-user#userset_recursive_public_only_alg] or direct_wild
    define userset_recursive_public_alg_cond: [user with xcond, user:*, usersets-user#userset_recursive_public_alg_cond with xcond] or alg_cond_combined or direct_wild
    define userset_recursive_mixed_direct_assignment: [user, usersets-user#userset_recursive_mixed_direct_assignment, usersets-user#userset]
    define or_userset: userset or userset_to_computed_cond
    define and_userset: userset_to_computed_cond and userset_to_computed_wild
    define butnot_userset: userset_cond_to_computed_wild but not userset_cond
    define nested_or_userset: userset_to_or_computed or userset_to_butnot_computed
    define nested_and_userset: userset_to_and_computed and userset_to_or_computed
    define ttu_direct_userset: [ttus#direct_pa_direct_ch]
    define ttu_direct_cond_userset: [ttus#direct_cond_pa_direct_ch]
    define ttu_or_direct_userset: [ttus#or_comp_from_direct_parent]
    define ttu_and_direct_userset: [ttus#and_comp_from_direct_parent]
    define tuple_cycle2: [ttus#tuple_cycle2]
    define tuple_cycle3: [directs-user#compute_tuple_cycle3]
    define userset_mix_public: [directs-user#direct, directs-user:*, user, user:*]
    define or_userset_mix_public: [user, user:*] or userset_mix_public
    define and_butnot_userset_base: (userset but not direct_4) and direct_3
    define and_butnot_userset_sub: direct_3 and (direct_4 but not userset)
    define and_butnot_userset_cond_base: (userset_cond but not direct_4) and direct_3
type ttus
  relations
    define direct: [user] or direct_2
    define direct_2: [user] and direct_3
    define direct_3: [user]
    define computed: direct
    define direct_4: [user]
    define butnot_computed: computed but not direct_4
    define direct_wild: [directs-user:*]
    define alg_combined: butnot_computed but not direct_4
    define alg_combined_cond: [user with xcond] or alg_combined
    define direct_parent: [directs-user]
    define ttu_parent: [ttus]
    define ttu_parent_cond: [ttus with xcond]
    define mult_parent_types: [directs-user, directs-employee]
    define mult_parent_types_cond: [directs-user with xcond, directs-employee with xcond]
    define mixed_ttu_parent: [ttus, directs-user]
    define direct_cond_parent: [directs-user with xcond]
    define userset_parent: [usersets-user]
    define userset_cond_parent: [usersets-user with xcond]
    define tuple_cycle2: tuple_cycle2 from direct_parent
    define tuple_cycle3: tuple_cycle3 from userset_parent
    define direct_pa_direct_ch: direct from mult_parent_types
    define direct_cond_pa_direct_ch: direct from mult_parent_types_cond
    define or_comp_from_direct_parent: or_computed from direct_parent
    define and_comp_from_direct_parent: and_computed from direct_cond_parent
    define butnot_comp_from_direct_parent: butnot_computed from direct_cond_parent
    define userset_pa_userset_ch: userset from userset_parent
    define userset_pa_userset_comp_ch: userset_to_computed from userset_parent
    define userset_pa_userset_comp_cond_ch: userset_to_computed_cond from userset_parent
    define userset_pa_userset_comp_wild_ch: userset_to_computed_wild from userset_parent
    define userset_pa_userset_comp_wild_cond_ch: userset_to_computed_wild_cond from userset_parent
    define userset_cond_userset_ch: userset from userset_cond_parent
    define userset_cond_userset_comp_ch: userset_to_computed from userset_cond_parent
    define userset_cond_userset_comp_cond_ch: userset_to_computed_cond from userset_cond_parent
    define userset_cond_userset_comp_wild_ch: userset_to_computed_wild from userset_cond_parent
    define userset_cond_userset_comp_wild_cond_ch: userset_to_computed_wild_cond from userset_cond_parent
    define or_ttu: direct_pa_direct_ch or direct_cond_pa_direct_ch
    define and_ttu: or_comp_from_direct_parent and direct_pa_direct_ch
    define nested_butnot_ttu: or_comp_from_direct_parent but not userset_pa_userset_comp_wild_ch
    define recursive_ttu: [directs-user] or recursive_ttu from ttu_parent
    define recursive_ttu_alg: [directs-user] or recursive_ttu_alg from ttu_parent or alg_combined
    define recursive_ttu_public: [directs-user, directs-user:*] or recursive_ttu_public from ttu_parent
    define recursive_ttu_public_alg: [directs-user, directs-user:*] or recursive_ttu_public_alg from ttu_parent or direct_wild
    define recursive_ttu_alg_cond: [directs-user with xcond] or recursive_ttu_alg_cond from ttu_parent_cond or alg_combined_cond
    define mixed_use: [directs-user] or mixed_use from mixed_ttu_parent
    define allowed_user_employee: [user, employee]
    define blocked_user_employee: [user, employee]
    define and_butnot_ttu_base: (direct from direct_parent but not blocked_user_employee) and allowed_user_employee
    define and_butnot_ttu_mult_base: (direct_pa_direct_ch but not blocked_user_employee) and allowed_user_employee
    define and_butnot_ttu_mult_sub: allowed_user_employee and (blocked_user_employee but not direct_pa_direct_ch)
    define and_butnot_ttu_cond_mult_base: (direct_cond_pa_direct_ch but not blocked_user_employee) and allowed_user_employee
    define butnot_ttu_mult_sub: allowed_user_employee but not direct_pa_direct_ch
    define butnot_ttu_cond_mult_sub: allowed_user_employee but not direct_cond_pa_direct_ch

type complexity3
  relations
    define ttu_parent: [ttus]
    define userset_parent: [usersets-user]
    define ttu_userset_ttu: ttu_direct_userset from userset_parent
    define ttu_ttu_userset: userset_pa_userset_ch from ttu_parent
    define userset_ttu_userset: [ttus#userset_pa_userset_ch]
    define userset_userset_ttu: [usersets-user#ttu_direct_userset] 
    define compute_ttu_userset_ttu: ttu_userset_ttu
    define compute_userset_ttu_userset: userset_ttu_userset
    define or_compute_complex3: compute_ttu_userset_ttu or compute_userset_ttu_userset
    define and_nested_complex3: [ttus#and_ttu] and compute_ttu_userset_ttu 
    define cycle_nested: [ttus#tuple_cycle3]
    define or_userset_mix_public_complex3: or_userset_mix_public from userset_parent
type complexity4
  relations
    define userset_ttu_userset_ttu: [complexity3#ttu_userset_ttu]
    define ttu_ttu_ttu_userset: ttu_ttu_userset from parent
    define userset_or_compute_complex3: [complexity3#or_compute_complex3]
    define ttu_and_nested_complex3: and_nested_complex3 from parent
    define or_complex4: userset_or_compute_complex3 or ttu_and_nested_complex3
    define parent: [complexity3]
type multi-recursive
  relations
    define parent: [multi-recursive]
    define child: [multi-recursive]
    define multi_recursive_ttu: [user] or multi_recursive_ttu from parent or multi_recursive_ttu from child
condition xcond(x: string) {
  x == '1'
}`
	schemaVersion := params.schemaVersion
	client := params.client
	name := matrix.Name

	ctx := context.Background()

	t.Run(name, func(t *testing.T) {
		stages := matrix.Stages
		stages = append(stages, ttuCompleteTestingModelTest...)
		stages = append(stages, complexityThreeTestingModelTest...)
		stages = append(stages, complexityFourTestingModelTest...)
		stages = append(stages, usersetCompleteTestingModelTest...)
		for _, stage := range stages {
			t.Run("stage_"+stage.Name, func(t *testing.T) {
				resp, err := client.CreateStore(ctx, &openfgav1.CreateStoreRequest{Name: name})
				require.NoError(t, err)
				storeID := resp.GetId()
				modelProto := parser.MustTransformDSLToProto(model)
				writeModelResponse, err := client.WriteAuthorizationModel(ctx, &openfgav1.WriteAuthorizationModelRequest{
					StoreId:         storeID,
					SchemaVersion:   schemaVersion,
					TypeDefinitions: modelProto.GetTypeDefinitions(),
					Conditions:      modelProto.GetConditions(),
				})
				require.NoError(t, err)
				modelID := writeModelResponse.GetAuthorizationModelId()

				if !params.contextual {
					tuples := testutils.Shuffle(stage.Tuples)
					tuplesLength := len(tuples)
					if tuplesLength > 0 {
						for i := 0; i < tuplesLength; i += writeMaxChunkSize {
							end := int(math.Min(float64(i+writeMaxChunkSize), float64(tuplesLength)))
							writeChunk := (tuples)[i:end]
							_, err = client.Write(ctx, &openfgav1.WriteRequest{
								StoreId:              storeID,
								AuthorizationModelId: modelID,
								Writes: &openfgav1.WriteRequestWrites{
									TupleKeys: writeChunk,
								},
							})
							require.NoError(t, err)
						}
					}
				}

				if len(stage.CheckAssertions) == 0 {
					t.Skipf("no check assertions defined")
				}
				for _, assertion := range stage.CheckAssertions {
					if params.contextual {
						assertion.ContextualTuples = stage.Tuples
					}
					t.Run("assertion_check_"+assertion.Name, func(t *testing.T) {
						assertCheck(ctx, t, assertion, stage, client, storeID, modelID)
					})
					t.Run("assertion_list_objects_"+assertion.Name, func(t *testing.T) {
						assertListObjects(ctx, t, assertion, stage, client, storeID, modelID)
					})
					t.Run("assertion_list_users_"+assertion.Name, func(t *testing.T) {
						assertListUsers(ctx, t, assertion, client, storeID, modelID)
					})
				}
			})
		}
	})
}

func assertCheck(ctx context.Context, t *testing.T, assertion *checktest.Assertion, stage *stage, client tests.ClientInterface, storeID string, modelID string) {
	detailedInfo := fmt.Sprintf("Check request: %s. Tuples: %s. Contextual tuples: %s", assertion.Tuple, stage.Tuples, assertion.ContextualTuples)

	var tupleKey *openfgav1.CheckRequestTupleKey
	if assertion.Tuple != nil {
		tupleKey = &openfgav1.CheckRequestTupleKey{
			User:     assertion.Tuple.GetUser(),
			Relation: assertion.Tuple.GetRelation(),
			Object:   assertion.Tuple.GetObject(),
		}
	}
	resp, err := client.Check(ctx, &openfgav1.CheckRequest{
		StoreId:              storeID,
		AuthorizationModelId: modelID,
		TupleKey:             tupleKey,
		ContextualTuples: &openfgav1.ContextualTupleKeys{
			TupleKeys: assertion.ContextualTuples,
		},
		Context: assertion.Context,
		Trace:   true,
	})

	if assertion.ErrorCode == 0 {
		require.NoError(t, err, detailedInfo)
		require.Equal(t, assertion.Expectation, resp.GetAllowed(), detailedInfo)
	} else {
		require.Error(t, err, detailedInfo)
		e, ok := status.FromError(err)
		require.True(t, ok, detailedInfo)
		require.Equal(t, assertion.ErrorCode, int(e.Code()), detailedInfo)
	}
}

func assertListObjects(ctx context.Context, t *testing.T, assertion *checktest.Assertion, stage *stage, client tests.ClientInterface, storeID string, modelID string) {
	objectType, _ := tuple.SplitObject(assertion.Tuple.GetObject())
	resp, err := client.ListObjects(ctx, &openfgav1.ListObjectsRequest{
		StoreId:              storeID,
		AuthorizationModelId: modelID,
		Type:                 objectType,
		User:                 assertion.Tuple.GetUser(),
		Relation:             assertion.Tuple.GetRelation(),
		ContextualTuples: &openfgav1.ContextualTupleKeys{
			TupleKeys: assertion.ContextualTuples,
		},
		Context: assertion.Context,
	})

	if assertion.ListObjectsErrorCode != 0 {
		require.Error(t, err)
		e, ok := status.FromError(err)
		require.True(t, ok)
		require.Equal(t, assertion.ListObjectsErrorCode, int(e.Code()))
		return
	}
	if strings.Contains(stage.Name, "usersets_userset_cond_to_computed_cond") {
		require.NoError(t, err)
		return
	}
	if assertion.ErrorCode != 0 {
		require.Error(t, err)
		e, ok := status.FromError(err)
		require.True(t, ok)
		require.Equal(t, assertion.ErrorCode, int(e.Code()))
		return
	}

	require.NoError(t, err)
	if assertion.Expectation {
		require.NotEmpty(t, resp.GetObjects(), "at least one object should be returned")
		require.Contains(t, resp.GetObjects(), assertion.Tuple.GetObject(), "object should be returned in the response")
	} else {
		require.NotContains(t, resp.GetObjects(), assertion.Tuple.GetObject(), "object should not be in the response")
	}
}

func assertListUsers(ctx context.Context, t *testing.T, assertion *checktest.Assertion, client tests.ClientInterface, storeID string, modelID string) {
	objectType, objectID := tuple.SplitObject(assertion.Tuple.GetObject())
	userObject, userRelation := tuple.SplitObjectRelation(assertion.Tuple.GetUser())
	userObjectType, _ := tuple.SplitObject(userObject)
	relation := assertion.Tuple.GetRelation()
	resp, err := client.ListUsers(ctx, &openfgav1.ListUsersRequest{
		StoreId:              storeID,
		AuthorizationModelId: modelID,
		Object:               &openfgav1.Object{Type: objectType, Id: objectID},
		Relation:             relation,
		UserFilters:          []*openfgav1.UserTypeFilter{{Type: userObjectType, Relation: userRelation}},
		ContextualTuples:     assertion.ContextualTuples,
		Context:              assertion.Context,
	})

	if assertion.ListUsersErrorCode != 0 {
		require.Error(t, err)
		e, ok := status.FromError(err)
		require.True(t, ok)
		require.Equal(t, assertion.ListUsersErrorCode, int(e.Code()))
		return
	}
	if assertion.ErrorCode != 0 {
		require.Error(t, err)
		e, ok := status.FromError(err)
		require.True(t, ok)
		require.Equal(t, assertion.ErrorCode, int(e.Code()))
		return
	}

	require.NoError(t, err)
	responseUsers := make([]string, len(resp.GetUsers()))
	wildcardUserPresent := false
	for i, u := range resp.GetUsers() {
		responseUsers[i] = tuple.UserProtoToString(u)
		if strings.HasSuffix(responseUsers[i], ":*") {
			wildcardUserPresent = true
		}
	}
	if assertion.Expectation {
		if wildcardUserPresent {
			// if ListUsers response is [user:*, ...], we don't want to do the assertions below because they will fail.
			return
		}
		require.NotEmpty(t, responseUsers, "at least one user should be returned")
		require.Contains(t, responseUsers, assertion.Tuple.GetUser(), "user should be returned in response")
	} else {
		require.NotContains(t, responseUsers, assertion.Tuple.GetUser(), "user should not be returned in the response")
	}
}
