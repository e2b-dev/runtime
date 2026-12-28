//go:build linux

package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go/buf/validate"
	"buf.build/go/protovalidate"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors"
	protovalidatemw "github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/protovalidate"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/recovery"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/selector"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"

	storagepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/sandbox/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

// storageCallLimit is a deadline on the handler's context of a
// SandboxStorageService call that storageCalls matches, which the handler
// must honour: one that does not runs on past it. An earlier caller deadline
// wins.
const storageCallLimit = 5 * time.Minute

// storageCallFailure is all a caller learns of a panic or of a validation that
// could not run: what either says can hold request text.
const storageCallFailure = "internal error"

// storageCalls matches the calls of SandboxStorageService that get a deadline,
// a fixed answer to a panic and request validation. ListSnapshotWrites
// predates the three and keeps the behaviour it was published with. Every
// unary call added to the service later is matched.
func storageCalls(_ context.Context, call interceptors.CallMeta) bool {
	return call.Service == storagepb.SandboxStorageService_ServiceDesc.ServiceName && call.Method != "ListSnapshotWrites"
}

// StorageServiceInterceptor runs, for the calls storageCalls matches and in
// this order: a panic answers one fixed message, the handler's context gets a
// deadline, and the request is checked against its contract. Every other unary
// call on the server goes to its handler after its name is parsed and matched.
//
// The check stops at a request's first broken rule. One that goes on holds
// every broken rule in memory, several hundred times the size of a request of
// empty entries, and the answer travels in the call's trailers, which a client
// limits.
func StorageServiceInterceptor() (grpc.UnaryServerInterceptor, error) {
	validator, err := protovalidate.New(protovalidate.WithFailFast())
	if err != nil {
		return nil, fmt.Errorf("create the request validator: %w", err)
	}

	// The stack says where it happened. The panic's value is neither answered
	// nor logged.
	recoverPanic := func(ctx context.Context, _ any) error {
		logger.L().Error(ctx, "panic in a storage service call", zap.Stack("stack"))

		return status.Error(codes.Internal, storageCallFailure)
	}
	deadline := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ctx, cancel := context.WithTimeout(ctx, storageCallLimit)
		defer cancel()

		return handler(ctx, req)
	}

	return selector.UnaryServerInterceptor(chain(
		recovery.UnaryServerInterceptor(recovery.WithRecoveryHandlerContext(recoverPanic)),
		deadline,
		protovalidatemw.UnaryServerInterceptor(requestValidator{rules: validator}),
	), selector.MatchFunc(storageCalls)), nil
}

// requestValidator replaces the error of a check that could not run with
// storageCallFailure, which the middleware answers as Internal: CEL recovers a
// panic in a rule and returns its value in such an error.
type requestValidator struct{ rules protovalidate.Validator }

func (v requestValidator) Validate(msg proto.Message, options ...protovalidate.ValidationOption) error {
	err := v.rules.Validate(msg, options...)
	if err == nil {
		return malformedTimestamp(msg)
	}
	if _, broken := errors.AsType[*protovalidate.ValidationError](err); broken {
		return err
	}

	return errors.New(storageCallFailure)
}

// malformedTimestamp names the first of msg's own timestamp fields whose nanos
// are outside a second: the rules read a time after it is normalized, so such
// a time passes them. A timestamp inside a nested or repeated message is not
// looked at.
func malformedTimestamp(msg proto.Message) error {
	message := msg.ProtoReflect()
	fields := message.Descriptor().Fields()
	for i := range fields.Len() {
		field := fields.Get(i)
		if field.Message() == nil || field.Message().FullName() != "google.protobuf.Timestamp" || field.IsList() || !message.Has(field) {
			continue
		}
		timestamp := message.Get(field).Message()
		if nanos := timestamp.Get(timestamp.Descriptor().Fields().ByName("nanos")).Int(); nanos >= 0 && nanos <= 999_999_999 {
			continue
		}

		return &protovalidate.ValidationError{Violations: []*protovalidate.Violation{{Proto: &validate.Violation{
			Field: &validate.FieldPath{Elements: []*validate.FieldPathElement{{
				FieldNumber: new(int32(field.Number())),
				FieldName:   new(string(field.Name())),
				FieldType:   descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
			}}},
			RuleId:  new("timestamp.nanos"),
			Message: new("nanos must be between 0 and 999999999"),
		}}}}
	}

	return nil
}

// chain runs interceptors as one, the first outermost.
func chain(first grpc.UnaryServerInterceptor, rest ...grpc.UnaryServerInterceptor) grpc.UnaryServerInterceptor {
	if len(rest) == 0 {
		return first
	}
	next := chain(rest[0], rest[1:]...)

	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		return first(ctx, req, info, func(ctx context.Context, req any) (any, error) {
			return next(ctx, req, info, handler)
		})
	}
}
