// Package secretmanagementauth binds a regional Secret Store call to its authenticated project and RPC.
package secretmanagementauth

import (
	"context"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const header = "authorization"

type projectRequest interface{ GetProjectId() string }

// Sign attaches a short-lived assertion to a call made over the cluster's TLS connection.
func Sign(key string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		body, ok := req.(projectRequest)
		if !ok || body.GetProjectId() == "" || key == "" {
			return status.Error(codes.Internal, "missing Secret Store authorization context")
		}
		assertion, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.RegisteredClaims{
			Subject: body.GetProjectId(), Audience: jwt.ClaimStrings{method}, ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute)),
		}).SignedString([]byte(key))
		if err != nil {
			return status.Error(codes.Internal, "could not authorize Secret Store request")
		}

		return invoke(metadata.AppendToOutgoingContext(ctx, header, "Bearer "+assertion), method, req, reply, conn, opts...)
	}
}

// Verify checks the actual message that will be sent to the private backend.
func Verify(ctx context.Context, key, method string, req any) error {
	values := metadata.ValueFromIncomingContext(ctx, header)
	if len(values) != 1 {
		return status.Error(codes.Unauthenticated, "missing Secret Store authorization")
	}
	body, ok := req.(projectRequest)
	if !ok || body.GetProjectId() == "" || key == "" {
		return status.Error(codes.PermissionDenied, "invalid Secret Store authorization")
	}
	token, bearer := strings.CutPrefix(values[0], "Bearer ")
	if !bearer {
		return status.Error(codes.PermissionDenied, "invalid Secret Store authorization")
	}
	_, err := jwt.ParseWithClaims(token, &jwt.RegisteredClaims{}, func(*jwt.Token) (any, error) { return []byte(key), nil },
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}), jwt.WithExpirationRequired(), jwt.WithAudience(method), jwt.WithSubject(body.GetProjectId()))
	if err != nil {
		return status.Error(codes.PermissionDenied, "invalid Secret Store authorization")
	}

	return nil
}
