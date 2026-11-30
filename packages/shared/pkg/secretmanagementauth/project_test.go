package secretmanagementauth

import (
	"context"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/secretsstore/management"
)

func TestAssertionIsBoundToTheProjectMethodAndCluster(t *testing.T) {
	t.Parallel()
	const key = "fixture-cluster-management-key"
	method := management.SecretManagementService_ListSecrets_FullMethodName
	req := &management.ListSecretsRequest{ProjectId: "project-a"}
	err := Sign(key)(t.Context(), method, req, nil, nil, func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		md, _ := metadata.FromOutgoingContext(ctx)
		incoming := metadata.NewIncomingContext(ctx, md)
		require.NoError(t, Verify(incoming, key, method, req))
		require.Equal(t, codes.PermissionDenied, status.Code(Verify(incoming, key, method, &management.ListSecretsRequest{ProjectId: "project-b"})))
		require.Equal(t, codes.PermissionDenied, status.Code(Verify(incoming, key, management.SecretManagementService_DeleteSecret_FullMethodName, req)))
		require.Equal(t, codes.PermissionDenied, status.Code(Verify(incoming, "different-cluster", method, req)))

		return nil
	})
	require.NoError(t, err)
	assertion, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.RegisteredClaims{Subject: req.GetProjectId(), Audience: jwt.ClaimStrings{method}, ExpiresAt: jwt.NewNumericDate(time.Now().Add(-time.Hour))}).SignedString([]byte(key))
	require.NoError(t, err)
	require.Equal(t, codes.PermissionDenied, status.Code(Verify(metadata.NewIncomingContext(t.Context(), metadata.Pairs(header, "Bearer "+assertion)), key, method, req)))
}
