package auth

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/ecr"
	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/v1/remote"

	templatemanager "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
)

// AWSAuthProvider implements authentication for AWS ECR
type AWSAuthProvider struct {
	registry   *templatemanager.AWSRegistry
	httpClient *http.Client
}

// NewAWSAuthProvider creates a new AWS auth provider.
func NewAWSAuthProvider(registry *templatemanager.AWSRegistry, httpClient *http.Client) *AWSAuthProvider {
	return &AWSAuthProvider{
		registry:   registry,
		httpClient: httpClient,
	}
}

// GetAuthOption returns the authentication option for AWS ECR
func (p *AWSAuthProvider) GetAuthOption(ctx context.Context) (remote.Option, error) {
	// Construct ECR client directly so host AWS env/config and EC2 IMDS are not consulted.
	opts := ecr.Options{
		Region: p.registry.GetAwsRegion(),
		Credentials: credentials.NewStaticCredentialsProvider(
			p.registry.GetAwsAccessKeyId(),
			p.registry.GetAwsSecretAccessKey(),
			"",
		),
	}
	if p.httpClient != nil {
		opts.HTTPClient = p.httpClient
	}
	ecrClient := ecr.New(opts)
	token, err := ecrClient.GetAuthorizationToken(ctx, &ecr.GetAuthorizationTokenInput{})
	if err != nil {
		return nil, fmt.Errorf("failed to get ECR authorization token: %w", err)
	}

	if len(token.AuthorizationData) == 0 {
		return nil, errors.New("no ECR authorization data returned")
	}

	// Decode the authorization token
	authData := token.AuthorizationData[0]
	decodedToken, err := base64.StdEncoding.DecodeString(*authData.AuthorizationToken)
	if err != nil {
		return nil, fmt.Errorf("failed to decode ECR token: %w", err)
	}

	// Parse the token (format is username:password)
	parts := strings.SplitN(string(decodedToken), ":", 2)
	if len(parts) != 2 {
		return nil, errors.New("invalid ECR token format")
	}

	return remote.WithAuth(&authn.Basic{
		Username: parts[0],
		Password: parts[1],
	}), nil
}
