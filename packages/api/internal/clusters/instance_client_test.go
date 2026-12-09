package clusters

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/mtls/servicetest"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

func TestLocalInstanceClientDialsWithTheHopCredentials(t *testing.T) {
	t.Parallel()

	creds := servicetest.NewCredentials()
	client, err := createClient(telemetry.NewNoopClient(), servicetest.GRPCServer(t), creds)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	client.Connection.Connect()
	servicetest.AwaitHandshake(t, creds)
}
