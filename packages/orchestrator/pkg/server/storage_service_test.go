//go:build linux

package server

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go/buf/validate"
	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service"
	e2bgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc"
	storagepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/sandbox/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

const (
	panicValue  = "panic-value-not-for-callers-5d1f"
	requestText = "request-text-not-for-callers-91c2"
)

// Each name is given to the interceptor as the server gives it a call's. The
// handler of a matched call runs under a deadline, and no other does.
func TestStorageCallsMatch(t *testing.T) {
	t.Parallel()

	interceptor, err := StorageServiceInterceptor()
	require.NoError(t, err)

	for method, want := range map[string]bool{
		storagepb.SandboxStorageService_ListSnapshotWrites_FullMethodName:    false,
		"/e2b.sandbox.storage.v1.SandboxStorageService/AnyOtherCall":         true,
		"/e2b.sandbox.storage.v1.SandboxStorageService/ListSnapshotWritesV2": true,
		"/e2b.sandbox.storage.v1.SandboxStorageServiceX/AnyOtherCall":        false,
		"/SandboxStorageService/AnyOtherCall":                                false,
		orchestrator.SandboxService_Create_FullMethodName:                    false,
	} {
		ran, matched := false, false
		_, err := interceptor(t.Context(), &emptypb.Empty{}, &grpc.UnaryServerInfo{FullMethod: method}, func(ctx context.Context, _ any) (any, error) {
			ran = true
			_, matched = ctx.Deadline()

			return nil, nil
		})
		require.NoError(t, err, method)
		assert.True(t, ran, "%s did not reach its handler", method)
		assert.Equal(t, want, matched, method)
	}
}

// Asked over a connection to the node's own server type, with the service's
// own client. A request that breaks a rule is refused with its first broken
// rule. One that breaks none reaches the handler, which refuses it here: this
// node has no setting for deletes.
func TestDeleteSnapshotFilesRequestRules(t *testing.T) {
	t.Parallel()

	type request = storagepb.DeleteSnapshotFilesRequest
	client := storagepb.NewSandboxStorageServiceClient(serve(t, &Server{info: &service.ServiceInfo{}}))
	canonical := wellFormedRequest().GetSnapshots()[0].GetBuildId()
	buildID := func(id string) func(*request) {
		return func(r *request) { r.GetSnapshots()[0].SetBuildId(id) }
	}

	for name, tc := range map[string]struct {
		change func(*request)
		broken []string
	}{
		"a build id in upper case":         {buildID(strings.ToUpper(canonical)), []string{"snapshots[0].build_id"}},
		"a build id without hyphens":       {buildID(strings.ReplaceAll(canonical, "-", "")), []string{"snapshots[0].build_id"}},
		"a shortened build id":             {buildID(canonical[:8]), []string{"snapshots[0].build_id"}},
		"an empty build id":                {buildID(""), []string{"snapshots[0].build_id"}},
		"a build id with a slash after it": {buildID(canonical + "/"), []string{"snapshots[0].build_id"}},
		"a build id with a path before it": {buildID("../" + canonical), []string{"snapshots[0].build_id"}},
		"an empty team id":                 {func(r *request) { r.GetSnapshots()[0].SetTeamId("") }, []string{"snapshots[0].team_id"}},
		"a team id that is no UUID":        {func(r *request) { r.GetSnapshots()[0].SetTeamId("team-1") }, []string{"snapshots[0].team_id"}},
		"an empty template id":             {func(r *request) { r.GetSnapshots()[0].SetTemplateId("") }, []string{"snapshots[0].template_id"}},
		"no snapshot":                      {func(r *request) { r.SetSnapshots(nil) }, []string{"snapshots"}},
		"no storage address":               {func(r *request) { r.SetStorageAddress("") }, []string{"storage_address"}},
		"no service id":                    {func(r *request) { r.SetServiceId("") }, []string{"service_id"}},
		"no time of the decision":          {func(r *request) { r.ClearDecidedAt() }, []string{"decided_at"}},
		"four faults at once":              {func(r *request) { proto.Reset(r) }, []string{"service_id", "decided_at", "storage_address", "snapshots"}},
		"a team id in upper case":          {func(r *request) { r.GetSnapshots()[0].SetTeamId(strings.ToUpper(r.GetSnapshots()[0].GetTeamId())) }, nil},
		"the first time of the year 1":     {func(r *request) { r.SetDecidedAt(&timestamppb.Timestamp{Seconds: -62135596800}) }, nil},
		"the last time of the year 9999":   {func(r *request) { r.SetDecidedAt(&timestamppb.Timestamp{Seconds: 253402300799, Nanos: 999999999}) }, nil},
		"a time past the year 9999":        {func(r *request) { r.SetDecidedAt(&timestamppb.Timestamp{Seconds: 253402300800}) }, []string{"decided_at"}},
		"a time before the year 1":         {func(r *request) { r.SetDecidedAt(&timestamppb.Timestamp{Seconds: -62135596801}) }, []string{"decided_at"}},
		"a time with nanos below zero":     {func(r *request) { r.SetDecidedAt(&timestamppb.Timestamp{Seconds: time.Now().Unix(), Nanos: -1}) }, []string{"decided_at"}},
		"a time with a second of nanos": {func(r *request) {
			r.SetDecidedAt(&timestamppb.Timestamp{Seconds: time.Now().Unix(), Nanos: 1_000_000_000})
		}, []string{"decided_at"}},
		"a request that keeps every rule": {func(*request) {}, nil},
	} {
		request := wellFormedRequest()
		tc.change(request)

		_, err := client.DeleteSnapshotFiles(t.Context(), request)

		if tc.broken == nil {
			assert.Equal(t, codes.FailedPrecondition, status.Code(err), name)

			continue
		}
		answer := status.Convert(err)
		if !assert.Equal(t, codes.InvalidArgument, answer.Code(), name) || !assert.Len(t, answer.Details(), 1, name) {
			continue
		}
		violations := answer.Details()[0].(*validate.Violations).GetViolations()
		if !assert.Len(t, violations, 1, "%s: the answer names one broken rule", name) {
			continue
		}
		field := protovalidate.FieldPathString(violations[0].GetField())
		assert.Contains(t, tc.broken, field, name)
		assert.Contains(t, answer.Message(), field, "%s: the message names the broken rule", name)
	}

	// 1,000 well-formed snapshots are 90 KB.
	large := wellFormedRequest()
	large.SetSnapshots(slices.Repeat(wellFormedRequest().GetSnapshots(), 1_000))
	_, err := client.DeleteSnapshotFiles(t.Context(), large)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err), "a large request that keeps every rule reaches the handler")

	noBuildID := wellFormedRequest().GetSnapshots()[0]
	noBuildID.SetBuildId("")
	large.SetSnapshots(append(large.GetSnapshots(), noBuildID, noBuildID))
	_, err = client.DeleteSnapshotFiles(t.Context(), large)
	answer := status.Convert(err)
	require.Equal(t, codes.InvalidArgument, answer.Code())
	require.Len(t, answer.Details(), 1)
	violations := answer.Details()[0].(*validate.Violations).GetViolations()
	require.Len(t, violations, 1, "a request names its first broken rule only")
	assert.Equal(t, "snapshots[1000].build_id", protovalidate.FieldPathString(violations[0].GetField()))
}

// Asked over a connection to a server built as the node builds its own,
// without the port's TLS options. A call that the interceptor does not match
// runs as it does without the interceptor: under no deadline, and with the
// server's own answer to a panic.
//
//nolint:paralleltest // the matched case replaces the global logger to read what a panic logs
func TestStorageServiceInterceptor(t *testing.T) {
	t.Run("calls that do not match", func(t *testing.T) {
		recorder := &callRecorder{}
		conn := serve(t, recorder)

		for name, call := range map[string]func() error{
			"SandboxService/List": func() error {
				_, err := orchestrator.NewSandboxServiceClient(conn).List(t.Context(), &emptypb.Empty{})

				return err
			},
			"ListSnapshotWrites": func() error {
				_, err := storagepb.NewSandboxStorageServiceClient(conn).ListSnapshotWrites(t.Context(), storagepb.ListSnapshotWritesRequest_builder{}.Build())

				return err
			},
		} {
			recorder.panics.Store(false)
			require.NoError(t, call(), name)
			assert.Nil(t, recorder.deadline.Load(), "%s got a deadline", name)

			recorder.panics.Store(true)
			answer := status.Convert(call())
			assert.Equal(t, codes.Unknown, answer.Code(), name)
			assert.Contains(t, answer.Message(), panicValue, name)
		}
	})

	t.Run("a matched call", func(t *testing.T) {
		core, logs := observer.New(zap.DebugLevel)
		t.Cleanup(logger.ReplaceGlobals(t.Context(), logger.NewTracedLoggerFromCore(core)))
		recorder := &callRecorder{}
		client := storagepb.NewSandboxStorageServiceClient(serve(t, recorder))
		handlerDeadline := func(ctx context.Context) time.Time {
			t.Helper()

			_, err := client.DeleteSnapshotFiles(ctx, wellFormedRequest())
			require.NoError(t, err)
			require.False(t, recorder.ended.Load(), "the handler's context had ended before the handler ran")
			deadline := recorder.deadline.Load()
			require.NotNil(t, deadline, "the handler's context has no deadline")

			return *deadline
		}

		start := time.Now()
		deadline := handlerDeadline(t.Context())
		assert.WithinRange(t, deadline, start.Add(5*time.Minute), time.Now().Add(5*time.Minute), "a call without a caller deadline gets the limit")

		start = time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		deadline = handlerDeadline(ctx)
		assert.WithinRange(t, deadline, start.Add(30*time.Second), time.Now().Add(30*time.Second), "an earlier caller deadline is kept")

		start = time.Now()
		ctx, cancel = context.WithTimeout(t.Context(), 6*time.Minute)
		defer cancel()
		deadline = handlerDeadline(ctx)
		assert.WithinRange(t, deadline, start.Add(5*time.Minute), time.Now().Add(5*time.Minute), "a later caller deadline is cut to the limit")

		calls := recorder.calls.Load()
		_, err := client.DeleteSnapshotFiles(t.Context(), storagepb.DeleteSnapshotFilesRequest_builder{}.Build())
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
		assert.Equal(t, calls, recorder.calls.Load(), "a request that breaks a rule reached the handler")

		recorder.panics.Store(true)
		marked := wellFormedRequest()
		marked.GetSnapshots()[0].SetTemplateId(requestText)
		_, err = client.DeleteSnapshotFiles(t.Context(), marked)
		assert.Equal(t, codes.Internal, status.Code(err))
		assert.Equal(t, "internal error", status.Convert(err).Message())
		assert.Empty(t, status.Convert(err).Details())

		// Neither request can be sent over a connection, so the interceptor
		// is called as the server calls it.
		interceptor, err := StorageServiceInterceptor()
		require.NoError(t, err)
		for name, request := range map[string]proto.Message{
			"a panic in validation":           panickingRequest{},
			"a rule that cannot be evaluated": unevaluableRequest(t, false),
		} {
			var answer error
			assert.NotPanics(t, func() {
				_, answer = interceptor(t.Context(), request, &grpc.UnaryServerInfo{FullMethod: storagepb.SandboxStorageService_DeleteSnapshotFiles_FullMethodName}, func(context.Context, any) (any, error) {
					assert.Fail(t, "the handler ran", name)

					return nil, nil
				})
			}, name)
			assert.Equal(t, codes.Internal, status.Code(answer), name)
			assert.Equal(t, "internal error", status.Convert(answer).Message(), name)
			assert.Empty(t, status.Convert(answer).Details(), name)
		}

		// A check that went on past a broken rule would meet the one that
		// cannot be evaluated, and answer Internal.
		_, stopped := interceptor(t.Context(), unevaluableRequest(t, true), &grpc.UnaryServerInfo{FullMethod: storagepb.SandboxStorageService_DeleteSnapshotFiles_FullMethodName}, func(context.Context, any) (any, error) {
			assert.Fail(t, "the handler ran")

			return nil, nil
		})
		assert.Equal(t, codes.InvalidArgument, status.Code(stopped), "the check went on past the first broken rule")

		panics := logs.FilterMessage("panic in a storage service call").All()
		require.Len(t, panics, 2)
		assert.Equal(t, zap.ErrorLevel, panics[0].Level, "a panic is logged as an error")
		assert.Contains(t, panics[0].ContextMap()["stack"], "(*callRecorder).DeleteSnapshotFiles", "the stack names the handler that panicked")
		for _, line := range logs.All() {
			logged := fmt.Sprint(line.Message, line.ContextMap())
			assert.NotContains(t, logged, panicValue)
			assert.NotContains(t, logged, requestText)
		}
	})
}

func wellFormedRequest() *storagepb.DeleteSnapshotFilesRequest {
	return storagepb.DeleteSnapshotFilesRequest_builder{
		ServiceId:      "6f1d2c9e-8a47-4b0e-9d53-2c7a1e5b4f60",
		DecidedAt:      timestamppb.Now(),
		StorageAddress: "https://account.blob.core.windows.net/container",
		Snapshots: []*storagepb.SnapshotFiles{storagepb.SnapshotFiles_builder{
			BuildId:    "6ba7b810-9dad-41d1-80b4-00c04fd430c8",
			TeamId:     "7c9e6679-7425-40de-944b-e07fc1f90ae7",
			TemplateId: "template-1",
		}.Build()},
	}.Build()
}

// panickingRequest panics when the validation reads it.
type panickingRequest struct{ proto.Message }

func (panickingRequest) ProtoReflect() protoreflect.Message { panic(panicValue) }

// unevaluableRequest returns a message whose rule on its field text cannot be
// evaluated: the error that the check returns holds the field's value. With
// brokenFirst the field before it breaks a rule.
func unevaluableRequest(t *testing.T, brokenFirst bool) proto.Message {
	t.Helper()

	field := func(name string, number int32, rule string) *descriptorpb.FieldDescriptorProto {
		options := &descriptorpb.FieldOptions{}
		proto.SetExtension(options, validate.E_Field, &validate.FieldRules{
			Cel: []*validate.Rule{{Id: new(name), Expression: new(rule)}},
		})

		return &descriptorpb.FieldDescriptorProto{
			Name:    new(name),
			Number:  new(number),
			Label:   descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
			Type:    descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
			Options: options,
		}
	}
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:       new(fmt.Sprintf("storage_service_test_%t.proto", brokenFirst)),
		Package:    new(fmt.Sprintf("storage_service_test_%t", brokenFirst)),
		Syntax:     new("proto3"),
		Dependency: []string{"buf/validate/validate.proto"},
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: new("Unevaluable"),
			Field: []*descriptorpb.FieldDescriptorProto{
				field("first", 1, fmt.Sprint(!brokenFirst)),
				field("text", 2, "{'known': true}[this]"),
			},
		}},
	}, protoregistry.GlobalFiles)
	require.NoError(t, err)
	request := dynamicpb.NewMessage(file.Messages().Get(0))
	request.Set(request.Descriptor().Fields().ByName("text"), protoreflect.ValueOfString(requestText))

	return request
}

// callRecorder serves one call of each service a test asks.
type callRecorder struct {
	orchestrator.UnimplementedSandboxServiceServer
	storagepb.UnimplementedSandboxStorageServiceServer

	calls    atomic.Int32
	ended    atomic.Bool
	deadline atomic.Pointer[time.Time]
	panics   atomic.Bool
}

func (r *callRecorder) record(ctx context.Context) {
	r.calls.Add(1)
	r.ended.Store(ctx.Err() != nil)
	r.deadline.Store(nil)
	if deadline, ok := ctx.Deadline(); ok {
		r.deadline.Store(&deadline)
	}
	if r.panics.Load() {
		panic(panicValue)
	}
}

func (r *callRecorder) List(ctx context.Context, _ *emptypb.Empty) (*orchestrator.SandboxListResponse, error) {
	r.record(ctx)

	return &orchestrator.SandboxListResponse{}, nil
}

func (r *callRecorder) ListSnapshotWrites(ctx context.Context, _ *storagepb.ListSnapshotWritesRequest) (*storagepb.ListSnapshotWritesResponse, error) {
	r.record(ctx)

	return storagepb.ListSnapshotWritesResponse_builder{}.Build(), nil
}

func (r *callRecorder) DeleteSnapshotFiles(ctx context.Context, _ *storagepb.DeleteSnapshotFilesRequest) (*storagepb.DeleteSnapshotFilesResponse, error) {
	r.record(ctx)

	return storagepb.DeleteSnapshotFilesResponse_builder{}.Build(), nil
}

type nodeServices interface {
	orchestrator.SandboxServiceServer
	storagepb.SandboxStorageServiceServer
}

// serve starts a server built as the node builds its own, without the port's
// TLS options, and returns a connection to it. services answers the two
// services a test asks.
func serve(t *testing.T, services nodeServices) *grpc.ClientConn {
	t.Helper()

	interceptor, err := StorageServiceInterceptor()
	require.NoError(t, err)
	server := e2bgrpc.NewGRPCServer(telemetry.NewNoopClient(),
		e2bgrpc.WithSandboxMetricAttributes(), e2bgrpc.WithMaxConnectionAge(0, 0), e2bgrpc.WithWaitForHandlers(),
		e2bgrpc.WithUnaryInterceptors(interceptor))
	orchestrator.RegisterSandboxServiceServer(server, services)
	storagepb.RegisterSandboxStorageServiceServer(server, services)
	listener := bufconn.Listen(1 << 20)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient("passthrough:///storage-service",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	return conn
}
