package check

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"
	parser "github.com/openfga/language/pkg/go/transformer"

	"github.com/openfga/openfga/cmd/run"
	internalcheck "github.com/openfga/openfga/internal/check"
	"github.com/openfga/openfga/internal/mocks"
	"github.com/openfga/openfga/internal/planner"
	"github.com/openfga/openfga/pkg/logger"
	"github.com/openfga/openfga/pkg/server/config"
	"github.com/openfga/openfga/pkg/testutils"
	"github.com/openfga/openfga/pkg/tuple"
	"github.com/openfga/openfga/pkg/typesystem"
	"github.com/openfga/openfga/tests"
)

func TestContextualTuplesMemory(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t)
	})
	client := tests.BuildClientInterface(t, "memory", []string{config.ExperimentalWeightedGraphCheck})
	t.Run("test_matrix_contextual_experimental", func(t *testing.T) {
		t.Parallel()
		runTestMatrix(t, testParams{schemaVersion: typesystem.SchemaVersion1_1, contextual: true, client: client})
	})
}

func TestMatrixMemory(t *testing.T) {
	runMatrixWithEngine(t, "memory")
}

func TestMatrixPostgres(t *testing.T) {
	runMatrixWithEngine(t, "postgres")
}

func TestMatrixMysql(t *testing.T) {
	runMatrixWithEngine(t, "mysql")
}

// TODO: re-enable after investigating write contention in test
// func TestMatrixSqlite(t *testing.T) {
//	runMatrixWithEngine(t, "sqlite")
//}

func TestMatrixSqliteMemory(t *testing.T) {
	runMatrixWithEngine(t, "sqlite:memory")
}

func runMatrixWithEngine(t *testing.T, engine string) {
	t.Cleanup(func() {
		goleak.VerifyNone(t)
	})

	optimizations := []string{
		config.ExperimentalCheckOptimizations,
		config.ExperimentalInlineExpressions,
	}
	weightedGraph := []string{
		config.ExperimentalWeightedGraphCheck,
		config.ExperimentalInlineExpressions,
	}
	// weightedGraphSQL additionally enables ExperimentalCheckSQLOptimizations, which is what gates
	// the weighted group strategy (weightedOptimizationsEnabled in internal/check). Without it the
	// resolver always falls back to the default strategy for grouped weight-1 edges.
	weightedGraphSQL := []string{
		config.ExperimentalWeightedGraphCheck,
		config.ExperimentalCheckSQLOptimizations,
		config.ExperimentalInlineExpressions,
	}
	// Force the check planner to choose strategies, rather than rely on sampling, and
	// record what they selected so we can verify the forced strategies actually ran.
	// The strategy names come from internal/check; internal/graph uses identical unexported names.
	forceDefault := func() *planner.HardcodedPlanner {
		return planner.NewHardcodedPlanner(internalcheck.DefaultStrategyName)
	}
	forceSpecialized := func() *planner.HardcodedPlanner {
		return planner.NewHardcodedPlanner(internalcheck.WeightTwoStrategyName, internalcheck.RecursiveStrategyName, internalcheck.DefaultStrategyName)
	}
	// forceWeighted prefers the weighted group strategy, then falls back through the specialized
	// edge strategies to default. The fallbacks are required: the planner is also consulted for
	// edge-level candidate sets that never include "weighted" (default always appears, so Select
	// cannot panic).
	forceWeighted := func() *planner.HardcodedPlanner {
		return planner.NewHardcodedPlanner(internalcheck.WeightedStrategyName, internalcheck.WeightTwoStrategyName, internalcheck.RecursiveStrategyName, internalcheck.DefaultStrategyName)
	}

	cases := []struct {
		name          string
		experimentals []string
		planner       *planner.HardcodedPlanner
		// wantSelected lists strategies the planner must select at least once.
		wantSelected []string
		// exclusive asserts the planner selected nothing outside wantSelected.
		exclusive bool
		// weightedDatastore marks assertions that only hold when the datastore exposes a
		// Resolver (postgres, sqlite). On memory/mysql the weighted group strategy is
		// unreachable and the resolver falls back to default, so the assertions are skipped.
		weightedDatastore bool
	}{
		{name: "with optimizations", experimentals: optimizations},
		{
			name: "without optimizations",
			experimentals: []string{
				config.ExperimentalInlineExpressions,
			},
		},
		{name: "with weighted graph", experimentals: weightedGraph},
		{name: "with optimizations forced default", experimentals: optimizations, planner: forceDefault(), wantSelected: []string{internalcheck.DefaultStrategyName}, exclusive: true},
		{name: "with optimizations forced specialized", experimentals: optimizations, planner: forceSpecialized(), wantSelected: []string{internalcheck.WeightTwoStrategyName, internalcheck.RecursiveStrategyName}},
		{name: "with weighted graph forced default", experimentals: weightedGraph, planner: forceDefault(), wantSelected: []string{internalcheck.DefaultStrategyName}, exclusive: true},
		{name: "with weighted graph forced specialized", experimentals: weightedGraph, planner: forceSpecialized(), wantSelected: []string{internalcheck.WeightTwoStrategyName, internalcheck.RecursiveStrategyName}},
		{name: "with weighted graph forced weighted", experimentals: weightedGraphSQL, planner: forceWeighted(), wantSelected: []string{internalcheck.WeightedStrategyName}, weightedDatastore: true},
	}

	for _, tc := range cases {
		var p planner.Manager
		if tc.planner != nil {
			p = tc.planner
			// Matrix subtests run in parallel, so they only finish once this test returns.
			// Cleanups run after all subtests complete (and before the goleak check above).
			t.Cleanup(func() {
				if subtestsFiltered() {
					return
				}
				if tc.weightedDatastore && !datastoreSupportsWeightedStrategy(engine) {
					return
				}
				selected := tc.planner.Selected()
				for _, name := range tc.wantSelected {
					assert.Positive(t, selected[name], "%s: strategy %q was never selected; selections: %v", tc.name, name, selected)
				}
				if tc.exclusive {
					assert.Len(t, selected, len(tc.wantSelected), "%s: expected only %v to be selected; selections: %v", tc.name, tc.wantSelected, selected)
				}
			})
		}
		client := tests.BuildClientInterfaceWithPlanner(t, engine, tc.experimentals, p)
		RunMatrixTests(t, engine, tc.name, client)
	}
}

// datastoreSupportsWeightedStrategy reports whether the engine's datastore exposes a non-nil
// Resolver, which is a precondition for the weighted group strategy (see internal/check:
// ResolveLogicalEdge). The memory and mysql datastores return a nil Resolver.
func datastoreSupportsWeightedStrategy(engine string) bool {
	switch engine {
	case "postgres", "sqlite", "sqlite:memory":
		return true
	default:
		return false
	}
}

// subtestsFiltered reports whether filtering may run only part of the matrix,
// making strategy-selection assertions unreliable.
func subtestsFiltered() bool {
	if f := flag.Lookup("test.skip"); f != nil && f.Value.String() != "" {
		return true
	}
	f := flag.Lookup("test.run")
	return f != nil && strings.Contains(f.Value.String(), "/")
}

func TestCheckMemory(t *testing.T) {
	testRunAll(t, "memory", config.ExperimentalCheckOptimizations, config.ExperimentalInlineExpressions)
	// need to deprecate some tests first before re-enabling
	// testRunAll(t, "memory", config.ExperimentalWeightedGraphCheck)
}

// TestCheckInlineExpressionsWeightedGraph verifies that $expression tuples evaluate
// correctly when the ExperimentalWeightedGraphCheck resolver is active.
func TestCheckInlineExpressionsWeightedGraph(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t)
	})
	cfg := testutils.MustDefaultConfigForParallelTests()
	cfg.Experimentals = append(cfg.Experimentals,
		config.ExperimentalWeightedGraphCheck,
		config.ExperimentalInlineExpressions,
	)
	cfg.Log.Level = "error"
	cfg.Datastore.Engine = "memory"

	tests.StartServer(t, cfg)
	conn := testutils.CreateGrpcConnection(t, cfg.GRPC.Addr)
	client := openfgav1.NewOpenFGAServiceClient(conn)

	ctx := context.Background()

	// Create store + model
	store, err := client.CreateStore(ctx, &openfgav1.CreateStoreRequest{Name: "inline-wg-test"})
	require.NoError(t, err)

	model := parser.MustTransformDSLToProto(`
		model
		  schema 1.1
		type user

		type document
		  relations
		    define editor: [user with $expression]
	`)
	writeModelResp, err := client.WriteAuthorizationModel(ctx, &openfgav1.WriteAuthorizationModelRequest{
		StoreId:         store.GetId(),
		TypeDefinitions: model.GetTypeDefinitions(),
		SchemaVersion:   model.GetSchemaVersion(),
	})
	require.NoError(t, err)

	condCtx, err := structpb.NewStruct(map[string]interface{}{
		"expression": "channel_id == 'X123456'",
		"parameters": map[string]interface{}{"channel_id": "string"},
	})
	require.NoError(t, err)

	_, err = client.Write(ctx, &openfgav1.WriteRequest{
		StoreId:              store.GetId(),
		AuthorizationModelId: writeModelResp.GetAuthorizationModelId(),
		Writes: &openfgav1.WriteRequestWrites{
			TupleKeys: []*openfgav1.TupleKey{
				tuple.NewTupleKeyWithCondition("document:1", "editor", "user:alice",
					"$expression", condCtx),
			},
		},
	})
	require.NoError(t, err)

	checkReq := func(channelID string) *openfgav1.CheckRequest {
		reqCtx, err := structpb.NewStruct(map[string]interface{}{"channel_id": channelID})
		require.NoError(t, err)
		return &openfgav1.CheckRequest{
			StoreId:              store.GetId(),
			AuthorizationModelId: writeModelResp.GetAuthorizationModelId(),
			TupleKey:             tuple.NewCheckRequestTupleKey("document:1", "editor", "user:alice"),
			Context:              reqCtx,
		}
	}

	t.Run("matching_context_allows", func(t *testing.T) {
		resp, err := client.Check(ctx, checkReq("X123456"))
		require.NoError(t, err)
		require.True(t, resp.GetAllowed())
	})

	t.Run("non_matching_context_denies", func(t *testing.T) {
		resp, err := client.Check(ctx, checkReq("WRONG"))
		require.NoError(t, err)
		require.False(t, resp.GetAllowed())
	})

	t.Run("missing_context_is_hard_error", func(t *testing.T) {
		_, err := client.Check(ctx, &openfgav1.CheckRequest{
			StoreId:              store.GetId(),
			AuthorizationModelId: writeModelResp.GetAuthorizationModelId(),
			TupleKey:             tuple.NewCheckRequestTupleKey("document:1", "editor", "user:alice"),
		})
		require.Error(t, err)
		e, ok := status.FromError(err)
		require.True(t, ok)
		require.Equal(t, 2000, int(e.Code()))
	})
}

func TestCheckPostgres(t *testing.T) {
	testRunAll(t, "postgres", config.ExperimentalCheckOptimizations, config.ExperimentalInlineExpressions)
}

func TestCheckMySQL(t *testing.T) {
	testRunAll(t, "mysql", config.ExperimentalCheckOptimizations, config.ExperimentalInlineExpressions)
}

func TestCheckSQLite(t *testing.T) {
	testRunAll(t, "sqlite", config.ExperimentalCheckOptimizations, config.ExperimentalInlineExpressions)
}

// TODO move elsewhere as this isn't asserting on just Check API logs.
func TestServerLogs(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t)
	})

	// create mock OTLP server so we can assert that field "trace_id" is populated
	otlpServerPort, otlpServerPortReleaser := testutils.TCPRandomPort()
	localOTLPServerURL := fmt.Sprintf("localhost:%d", otlpServerPort)
	otlpServerPortReleaser()
	_ = mocks.NewMockTracingServer(t, otlpServerPort)

	cfg := testutils.MustDefaultConfig()
	cfg.Experimentals = append(cfg.Experimentals, config.ExperimentalCheckOptimizations)
	cfg.Trace.Enabled = true
	cfg.Trace.OTLP.Endpoint = localOTLPServerURL
	cfg.Datastore.Engine = "memory"

	observerLogger, logs := observer.New(zap.DebugLevel)
	serverCtx := &run.ServerContext{
		Logger: &logger.ZapLogger{
			Logger: zap.New(observerLogger),
		},
	}

	// We're starting a full fledged server because the logs we
	// want to observe are emitted on the interceptors/middleware layer.
	tests.StartServerWithContext(t, cfg, serverCtx)

	conn := testutils.CreateGrpcConnection(t, cfg.GRPC.Addr,
		grpc.WithUserAgent("test-user-agent"),
	)
	client := openfgav1.NewOpenFGAServiceClient(conn)

	createStoreResp, err := client.CreateStore(context.Background(), &openfgav1.CreateStoreRequest{
		Name: "openfga-demo",
	})
	require.NoError(t, err)

	storeID := createStoreResp.GetId()

	model := parser.MustTransformDSLToProto(`
		model
			schema 1.1
		type user

		type document
			relations
				define viewer: [user]`)

	writeModelResp, err := client.WriteAuthorizationModel(context.Background(), &openfgav1.WriteAuthorizationModelRequest{
		StoreId:         storeID,
		SchemaVersion:   typesystem.SchemaVersion1_1,
		TypeDefinitions: model.GetTypeDefinitions(),
		Conditions:      model.GetConditions(),
	})
	require.NoError(t, err)

	authorizationModelID := writeModelResp.GetAuthorizationModelId()

	_, err = client.Write(context.Background(), &openfgav1.WriteRequest{
		StoreId: storeID,
		Writes: &openfgav1.WriteRequestWrites{
			TupleKeys: []*openfgav1.TupleKey{
				{Object: "document:1", Relation: "viewer", User: "user:anne"},
			},
		},
	})
	require.NoError(t, err)

	// clear all write logs
	logs.TakeAll()

	type test struct {
		_name           string
		endpoint        string
		grpcReq         *openfgav1.CheckRequest
		httpReqBody     io.Reader
		expectedError   bool
		expectedContext map[string]interface{}
	}

	tests := []test{
		{
			_name:    "grpc_check_success",
			endpoint: "check",
			grpcReq: &openfgav1.CheckRequest{
				AuthorizationModelId: authorizationModelID,
				StoreId:              storeID,
				TupleKey:             tuple.NewCheckRequestTupleKey("document:1", "viewer", "user:anne"),
			},
			expectedContext: map[string]interface{}{
				"grpc_service":                "openfga.v1.OpenFGAService",
				"grpc_method":                 "Check",
				"grpc_type":                   "unary",
				"grpc_code":                   int32(0),
				"raw_request":                 fmt.Sprintf(`{"store_id":"%s","tuple_key":{"object":"document:1","relation":"viewer","user":"user:anne"},"contextual_tuples":null,"authorization_model_id":"%s","trace":false,"context":null, "consistency":"UNSPECIFIED"}`, storeID, authorizationModelID),
				"raw_response":                `{"allowed":true,"resolution":""}`,
				"authorization_model_id":      authorizationModelID,
				"store_id":                    storeID,
				"user_agent":                  "test-user-agent" + " grpc-go/" + grpc.Version,
				"request.dispatch_throttled":  false,
				"request.datastore_throttled": false,
			},
		},
		{
			_name:    "http_check_success",
			endpoint: "check",
			httpReqBody: bytes.NewBufferString(`{
  "tuple_key": {
    "user": "user:anne",
    "relation": "viewer",
    "object": "document:1"
  },
  "authorization_model_id": "` + authorizationModelID + `"
}`),
			expectedContext: map[string]interface{}{
				"grpc_service":                "openfga.v1.OpenFGAService",
				"grpc_method":                 "Check",
				"grpc_type":                   "unary",
				"grpc_code":                   int32(0),
				"raw_request":                 fmt.Sprintf(`{"store_id":"%s","tuple_key":{"object":"document:1","relation":"viewer","user":"user:anne"},"contextual_tuples":null,"authorization_model_id":"%s","trace":false,"context":null, "consistency":"UNSPECIFIED"}`, storeID, authorizationModelID),
				"raw_response":                `{"allowed":true,"resolution":""}`,
				"authorization_model_id":      authorizationModelID,
				"store_id":                    storeID,
				"user_agent":                  "test-user-agent",
				"request.dispatch_throttled":  false,
				"request.datastore_throttled": false,
			},
		},
		{
			_name:    "grpc_check_error",
			endpoint: "check",
			grpcReq: &openfgav1.CheckRequest{
				AuthorizationModelId: authorizationModelID,
				StoreId:              storeID,
				TupleKey:             tuple.NewCheckRequestTupleKey("", "viewer", "user:anne"),
			},
			expectedError: true,
			expectedContext: map[string]interface{}{
				"grpc_service": "openfga.v1.OpenFGAService",
				"grpc_method":  "Check",
				"grpc_type":    "unary",
				"grpc_code":    int32(2000),
				"raw_request":  fmt.Sprintf(`{"store_id":"%s","tuple_key":{"object":"","relation":"viewer","user":"user:anne"},"contextual_tuples":null,"authorization_model_id":"%s","trace":false,"context":null,"consistency":"UNSPECIFIED"}`, storeID, authorizationModelID),
				"raw_response": `{"code":"validation_error", "message":"invalid CheckRequestTupleKey.Object: value does not match regex pattern \"^[^\\\\s]{2,256}$\""}`,
				"store_id":     storeID,
				"user_agent":   "test-user-agent" + " grpc-go/" + grpc.Version,
			},
		},
		{
			_name:    "http_check_error",
			endpoint: "check",
			httpReqBody: bytes.NewBufferString(`{
  "tuple_key": {
    "user": "user:anne",
    "relation": "viewer"
  },
  "authorization_model_id": "` + authorizationModelID + `"
}`),
			expectedError: true,
			expectedContext: map[string]interface{}{
				"grpc_service": "openfga.v1.OpenFGAService",
				"grpc_method":  "Check",
				"grpc_type":    "unary",
				"grpc_code":    int32(2000),
				"raw_request":  fmt.Sprintf(`{"store_id":"%s","tuple_key":{"object":"","relation":"viewer","user":"user:anne"},"contextual_tuples":null,"authorization_model_id":"%s","trace":false,"context":null,"consistency":"UNSPECIFIED"}`, storeID, authorizationModelID),
				"raw_response": `{"code":"validation_error", "message":"invalid CheckRequestTupleKey.Object: value does not match regex pattern \"^[^\\\\s]{2,256}$\""}`,
				"store_id":     storeID,
				"user_agent":   "test-user-agent",
			},
		},
		{
			_name:    "streamed_list_objects_success",
			endpoint: "streamed-list-objects",
			httpReqBody: bytes.NewBufferString(`{
  "type": "document",
  "relation": "viewer",
  "user": "user:anne",
  "authorization_model_id": "` + authorizationModelID + `"
}`),
			expectedError: false,
			expectedContext: map[string]interface{}{
				"grpc_service":                "openfga.v1.OpenFGAService",
				"grpc_method":                 "StreamedListObjects",
				"grpc_type":                   "server_stream",
				"grpc_code":                   int32(0),
				"raw_request":                 fmt.Sprintf(`{"authorization_model_id":"%s","context":null,"contextual_tuples":null,"relation":"viewer","store_id":"%s","type":"document","user":"user:anne","consistency":"UNSPECIFIED"}`, authorizationModelID, storeID),
				"raw_response":                `{"object":"document:1"}`,
				"store_id":                    storeID,
				"authorization_model_id":      authorizationModelID,
				"user_agent":                  "test-user-agent",
				"request.dispatch_throttled":  false,
				"request.datastore_throttled": false,
			},
		},
	}

	for _, test := range tests {
		t.Run(test._name, func(t *testing.T) {
			// clear observed logs after each run. We expect each test to log one line
			defer logs.TakeAll()

			if test.grpcReq != nil {
				_, err = client.Check(context.Background(), test.grpcReq)
			} else if test.httpReqBody != nil {
				var httpReq *http.Request
				httpReq, err = http.NewRequest("POST", "http://"+cfg.HTTP.Addr+"/stores/"+storeID+"/"+test.endpoint, test.httpReqBody)
				require.NoError(t, err)

				httpReq.Header.Set("User-Agent", "test-user-agent")
				client := &http.Client{}
				var resp *http.Response

				resp, err = client.Do(httpReq)
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}
			if test.expectedError && test.grpcReq != nil {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			actualLogs := logs.All()
			require.Len(t, actualLogs, 1)

			fields := actualLogs[0].ContextMap()
			require.Equal(t, test.expectedContext["grpc_service"], fields["grpc_service"])
			require.Equal(t, test.expectedContext["grpc_method"], fields["grpc_method"])
			require.Equal(t, test.expectedContext["grpc_type"], fields["grpc_type"])
			require.Equal(t, test.expectedContext["grpc_code"], fields["grpc_code"])
			require.JSONEq(t, test.expectedContext["raw_request"].(string), string(fields["raw_request"].(json.RawMessage)))
			require.JSONEq(t, test.expectedContext["raw_response"].(string), string(fields["raw_response"].(json.RawMessage)))
			require.Equal(t, test.expectedContext["authorization_model_id"], fields["authorization_model_id"])
			require.Equal(t, test.expectedContext["store_id"], fields["store_id"])
			require.Equal(t, test.expectedContext["user_agent"], fields["user_agent"])
			require.NotEmpty(t, fields["peer.address"])
			require.NotEmpty(t, fields["request_id"])
			require.NotEmpty(t, fields["trace_id"])
			require.Equal(t, fields["request_id"], fields["trace_id"])
			require.Contains(t, fields, "query_duration_ms")
			if !test.expectedError {
				require.NotEmpty(t, fields["datastore_query_count"])
				require.GreaterOrEqual(t, fields["dispatch_count"], float64(0))
				require.Equal(t, test.expectedContext["request.dispatch_throttled"], fields["request.dispatch_throttled"])
				require.Equal(t, test.expectedContext["request.datastore_throttled"], fields["request.datastore_throttled"])
				require.GreaterOrEqual(t, len(fields), 15)
			} else {
				require.Len(t, fields, 13)
			}
		})
	}
}

func testRunAll(t *testing.T, engine string, flags ...string) {
	t.Cleanup(func() {
		goleak.VerifyNone(t)
	})
	cfg := testutils.MustDefaultConfigForParallelTests()
	cfg.Experimentals = append(cfg.Experimentals, flags...)
	cfg.Log.Level = "error"
	cfg.Datastore.Engine = engine
	cfg.SharedIterator.Enabled = true
	cfg.CheckIteratorCache.Enabled = true

	tests.StartServer(t, cfg)

	conn := testutils.CreateGrpcConnection(t, cfg.GRPC.Addr)

	RunAllTests(t, openfgav1.NewOpenFGAServiceClient(conn))
}
