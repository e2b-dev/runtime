package edge

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/e2b-dev/infra/packages/shared/pkg/clusters/instances"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	edgeapi "github.com/e2b-dev/infra/packages/shared/pkg/http/edge"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// Cluster is the access to one remote cluster through its edge: the edge API,
// discovery over it, and the gRPC connections its instances share.
type Cluster struct {
	HTTP      *edgeapi.ClientWithResponses
	Discovery servicediscovery.Discoverer

	connections *Connections
	token       string
	endpointTLS bool
}

func NewCluster(tel *telemetry.Client, clusterID uuid.UUID, endpoint string, endpointTLS bool, token string, limits Limits) (*Cluster, error) {
	httpClient, err := NewHTTPClient(endpoint, endpointTLS, token)
	if err != nil {
		return nil, err
	}

	dial := func() []grpc.DialOption { return DialOptions(tel, endpoint, endpointTLS) }

	return &Cluster{
		HTTP:        httpClient,
		Discovery:   servicediscovery.NewRemote(httpClient),
		connections: NewConnections(clusterID, endpoint, dial, limits),
		token:       token,
		endpointTLS: endpointTLS,
	}, nil
}

// Acquire returns a pooled connection and the call option that routes calls
// on it to instance. The edge routes by the instance's WorkloadID, the service
// instance ID of one run: its NodeID would reach whatever runs on that machine
// now. The caller holds the connection until it calls release.
func (c *Cluster) Acquire(ctx context.Context, instance servicediscovery.Instance) (conn *grpc.ClientConn, release func(), auth grpc.CallOption, err error) {
	conn, release, err = c.connections.Acquire(ctx)
	if err != nil {
		return nil, nil, nil, err
	}

	return conn, release, grpc.PerRPCCredentials(Authorization{Token: c.token, ServiceInstanceID: instance.WorkloadID, TLS: c.endpointTLS}), nil
}

// Close closes the pooled connections; Acquire fails from then on.
func (c *Cluster) Close() error {
	return c.connections.Close()
}

// NewHTTPClient returns an edge API client that authenticates every request
// with token.
func NewHTTPClient(endpoint string, endpointTLS bool, token string) (*edgeapi.ClientWithResponses, error) {
	scheme := "http"
	if endpointTLS {
		scheme = "https"
	}

	client, err := edgeapi.NewClientWithResponses(scheme+"://"+endpoint, edgeapi.WithRequestEditorFn(func(_ context.Context, req *http.Request) error {
		req.Header.Set(consts.EdgeApiAuthHeader, token)

		return nil
	}))
	if err != nil {
		return nil, fmt.Errorf("failed to create edge client for %s: %w", endpoint, err)
	}

	return client, nil
}

// DialOptions are the options of a gRPC connection to an edge endpoint.
func DialOptions(tel *telemetry.Client, endpoint string, endpointTLS bool) []grpc.DialOption {
	if !endpointTLS {
		return instances.DialOptions(tel, insecure.NewCredentials())
	}

	// AWS ALB terminates TLS with 1.2 by default.
	creds := credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})

	return append(instances.DialOptions(tel, creds), grpc.WithAuthority(endpoint))
}
