package handlers

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

func TestSandboxesRefresh(t *testing.T) {
	t.Parallel()

	t.Run("a longer duration extends the sandbox", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		sandboxID := f.started(t, sandbox.StateRunning, time.Now(), f.teamMaxLifetime(t))

		before := time.Now()
		endTime, err := NewSandboxesService(f.api).Refresh(t.Context(), f.teamID, sandboxID, new(30*time.Minute))

		require.NoError(t, err)
		assert.False(t, endTime.Before(before.Add(30*time.Minute)))
		assert.True(t, endTime.Equal(f.endTime(t, sandboxID)))
	})

	t.Run("an unset or short duration takes the default", func(t *testing.T) {
		t.Parallel()

		for _, duration := range []*time.Duration{nil, new(time.Duration(0)), new(time.Second)} {
			f := newTimeoutFixture(t)
			// Its end time has passed, so the default moves it later.
			sandboxID := f.started(t, sandbox.StateRunning, time.Now().Add(-2*time.Minute), f.teamMaxLifetime(t))

			before := time.Now()
			endTime, err := NewSandboxesService(f.api).Refresh(t.Context(), f.teamID, sandboxID, duration)
			after := time.Now()

			require.NoError(t, err)
			assert.False(t, endTime.Before(before.Add(sandbox.SandboxTimeoutDefault)), "%v", duration)
			assert.False(t, endTime.After(after.Add(sandbox.SandboxTimeoutDefault)), "%v", duration)
		}
	})

	t.Run("a later end time stays", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		sandboxID := f.started(t, sandbox.StateRunning, time.Now(), f.teamMaxLifetime(t))
		_, err := NewSandboxesService(f.api).SetTimeout(t.Context(), f.teamID, sandboxID, time.Hour)
		require.NoError(t, err)
		later := f.endTime(t, sandboxID)

		endTime, err := NewSandboxesService(f.api).Refresh(t.Context(), f.teamID, sandboxID, new(time.Minute))

		require.NoError(t, err)
		assert.True(t, endTime.Equal(later), "%s != %s", endTime, later)
		assert.True(t, f.endTime(t, sandboxID).Equal(later))
	})

	t.Run("a client ID suffix is dropped", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		sandboxID := f.started(t, sandbox.StateRunning, time.Now(), f.teamMaxLifetime(t))

		_, err := NewSandboxesService(f.api).Refresh(t.Context(), f.teamID, sandboxID+"-6532622b", nil)

		require.NoError(t, err)
	})

	t.Run("a sandbox past its max lifetime is a bad request", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		sandboxID := f.started(t, sandbox.StateRunning, time.Now().Add(-2*time.Hour), time.Hour)

		_, err := NewSandboxesService(f.api).Refresh(t.Context(), f.teamID, sandboxID, nil)

		requireAPIError(t, err, http.StatusBadRequest, "Max instance length exceeded")
		apiErr, _ := errors.AsType[*api.APIError](err)
		require.ErrorIs(t, apiErr.Err, sandboxes.ErrMaxLifetimeExceeded)
	})

	t.Run("another team's sandbox is not found", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		sandboxID := f.started(t, sandbox.StateRunning, time.Now(), f.teamMaxLifetime(t))

		_, err := NewSandboxesService(f.api).Refresh(t.Context(), testutils.CreateTestTeam(t, f.db), sandboxID, nil)

		requireAPIError(t, err, http.StatusNotFound, utils.SandboxNotFoundMsg(sandboxID))
	})

	t.Run("an invalid sandbox ID is a bad request", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)

		_, err := NewSandboxesService(f.api).Refresh(t.Context(), f.teamID, "a-b-c", nil)

		requireAPIError(t, err, http.StatusBadRequest, "Invalid sandbox ID")
	})
}

// retainable lets the fixture's orchestrator change a paused sandbox's
// retention.
func (f killFixture) retainable() killFixture {
	f.api.orchestrator = orchestrator.NewTestOrchestratorWithDB(f.store, f.db.SqlcClient, f.api.snapshotCache)

	return f
}

func (f killFixture) snapshotExpiry(t *testing.T, sandboxID string) pgtype.Timestamptz {
	t.Helper()

	var expiresAt pgtype.Timestamptz
	require.NoError(t, f.db.SqlcClient.Pool().QueryRow(t.Context(), "SELECT expires_at FROM public.snapshots WHERE sandbox_id = $1", sandboxID).Scan(&expiresAt))

	return expiresAt
}

func TestSandboxesSetPausedRetention(t *testing.T) {
	t.Parallel()

	t.Run("a paused sandbox's expiry restarts from now", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t).retainable()
		sandboxID := f.pausedWithExpiry(t, time.Minute)

		before := time.Now()
		require.NoError(t, NewSandboxesService(f.api).SetPausedRetention(t.Context(), f.teamID, sandboxID+"-6532622b", new(2*time.Hour)))
		after := time.Now()

		expiresAt := f.snapshotExpiry(t, sandboxID)
		require.True(t, expiresAt.Valid)
		assert.False(t, expiresAt.Time.Before(before.Add(2*time.Hour).Truncate(time.Second)))
		assert.False(t, expiresAt.Time.After(after.Add(2*time.Hour)))
	})

	t.Run("nil removes a paused sandbox's expiry", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t).retainable()
		sandboxID := f.pausedWithExpiry(t, time.Minute)

		require.NoError(t, NewSandboxesService(f.api).SetPausedRetention(t.Context(), f.teamID, sandboxID, nil))

		assert.False(t, f.snapshotExpiry(t, sandboxID).Valid)
	})

	t.Run("another team's sandbox is not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t).retainable()
		sandboxID := f.pausedWithExpiry(t, time.Minute)

		err := NewSandboxesService(f.api).SetPausedRetention(t.Context(), testutils.CreateTestTeam(t, f.db), sandboxID, nil)

		requireAPIError(t, err, http.StatusNotFound, utils.SandboxNotFoundMsg(sandboxID))
	})
}

func TestSandboxesUpdateNetwork(t *testing.T) {
	t.Parallel()

	t.Run("an unknown sandbox is not found under its short ID", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID := "i" + id.Generate()

		err := NewSandboxesService(f.api).UpdateNetwork(t.Context(), f.teamID, sandboxID+"-6532622b", sandboxes.NetworkUpdate{AllowOut: new([]string{"1.1.1.1"})})

		requireAPIError(t, err, http.StatusNotFound, utils.SandboxNotFoundMsg(sandboxID))
	})

	t.Run("an invalid DNS server is refused before the sandbox is read", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)

		err := NewSandboxesService(f.api).UpdateNetwork(t.Context(), f.teamID, "i"+id.Generate(), sandboxes.NetworkUpdate{
			AllowOut:   new([]string{"example.com"}),
			DenyOut:    new([]string{"0.0.0.0/0"}),
			DNSServers: new([]string{"dns.example.com"}),
		})

		requireAPIError(t, err, http.StatusBadRequest, "invalid DNS server dns.example.com: must be an IPv4 address")
	})

	t.Run("another team's sandbox is not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID, _ := f.runWith(t, nil, nil)

		err := NewSandboxesService(f.api).UpdateNetwork(t.Context(), testutils.CreateTestTeam(t, f.db), sandboxID, sandboxes.NetworkUpdate{})

		requireAPIError(t, err, http.StatusNotFound, utils.SandboxNotFoundMsg(sandboxID))
	})
}

// The update is the REST body that leaves out, and sends empty, the same
// fields.
func TestMapNetworkUpdate(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		update sandboxes.NetworkUpdate
		body   string
	}{
		"nothing": {sandboxes.NetworkUpdate{}, `{}`},
		"empty values": {
			sandboxes.NetworkUpdate{
				AllowOut:   new([]string{}),
				DenyOut:    new([]string{}),
				DNSServers: new([]string{}),
				Rules: &map[string][]sandboxes.NetworkRuleDetail{
					"a.example.com": {{}, {Transform: &sandboxes.NetworkTransform{}}, {Transform: &sandboxes.NetworkTransform{Headers: &map[string]string{}}}},
					"b.example.com": {},
				},
			},
			`{"allowOut":[],"denyOut":[],"dnsServers":[],"rules":{"a.example.com":[{},{"transform":{}},{"transform":{"headers":{}}}],"b.example.com":[]}}`,
		},
		"every field": {
			sandboxes.NetworkUpdate{
				AllowOut:   new([]string{"example.com"}),
				DenyOut:    new([]string{"0.0.0.0/0"}),
				DNSServers: new([]string{"1.1.1.1"}),
				EgressProxy: &sandboxes.EgressProxy{
					Address:  "proxy.example.com:1080",
					Username: new("user"),
					Password: new("secret"),
					TLS:      &sandboxes.EgressProxyTLS{Enabled: true, ServerName: new("proxy.example.com"), CACert: new("PEM")},
				},
				Rules: &map[string][]sandboxes.NetworkRuleDetail{
					"api.example.com": {{Transform: &sandboxes.NetworkTransform{Headers: &map[string]string{"Authorization": "Bearer x"}}}},
				},
				AllowInternetAccess: new(false),
			},
			`{"allowOut":["example.com"],"denyOut":["0.0.0.0/0"],"dnsServers":["1.1.1.1"],` +
				`"egressProxy":{"address":"proxy.example.com:1080","username":"user","password":"secret","tls":{"enabled":true,"serverName":"proxy.example.com","caCert":"PEM"}},` +
				`"rules":{"api.example.com":[{"transform":{"headers":{"Authorization":"Bearer x"}}}]},"allow_internet_access":false}`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var want api.SandboxNetworkUpdateConfig
			require.NoError(t, json.Unmarshal([]byte(tc.body), &want))
			assert.Equal(t, want, mapNetworkUpdate(tc.update))
		})
	}
}
