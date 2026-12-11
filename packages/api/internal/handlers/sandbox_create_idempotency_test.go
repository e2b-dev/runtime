package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	templatecache "github.com/e2b-dev/infra/packages/api/internal/cache/templates"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/middleware/idempotency"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	sharedmiddleware "github.com/e2b-dev/infra/packages/shared/pkg/middleware"
	redisutils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

func TestPostV2SandboxesSuppliesIdempotencyFields(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name            string
		projectDefault  *bool
		projectLocal    *bool
		retryLocal      *bool
		first           string
		retry           string
		wantRetryStatus int
	}{
		{
			name:  "ignored fields do not change the request",
			first: `{"templateID":"/"}`, retry: `{"templateID":"/","ignored":true}`,
			wantRetryStatus: http.StatusBadRequest,
		},
		{
			name:  "unconfigured project retains the legacy public fingerprint",
			first: `{"templateID":"/","network":{"allowPublicTraffic":true}}`,
			retry: `{"templateID":"/","network":{}}`, wantRetryStatus: http.StatusBadRequest,
		},
		{
			name: "configured private project distinguishes omission", projectDefault: new(false),
			first: `{"templateID":"/","network":{"allowPublicTraffic":true}}`,
			retry: `{"templateID":"/","network":{}}`, wantRetryStatus: http.StatusConflict,
		},
		{
			name: "configured public project distinguishes omission", projectDefault: new(true),
			first: `{"templateID":"/","network":{"allowPublicTraffic":true}}`,
			retry: `{"templateID":"/","network":{}}`, wantRetryStatus: http.StatusConflict,
		},
		{
			name: "an inherited localhost default does not match an explicit equal value", projectLocal: new(false),
			first: `{"templateID":"/","network":{}}`,
			retry: `{"templateID":"/","network":{"exposeLocalhostPorts":false}}`, wantRetryStatus: http.StatusConflict,
		},
		{
			name: "an explicit localhost value does not match an inherited equal default", projectLocal: new(false),
			first: `{"templateID":"/","network":{"exposeLocalhostPorts":false}}`,
			retry: `{"templateID":"/","network":{}}`, wantRetryStatus: http.StatusConflict,
		},
		{
			name: "an unchanged localhost default replays", projectLocal: new(false), retryLocal: new(false),
			first: `{"templateID":"/","network":{}}`,
			retry: `{"templateID":"/","network":{}}`, wantRetryStatus: http.StatusBadRequest,
		},
		{
			name: "a changed localhost default changes the fingerprint", projectLocal: new(false), retryLocal: new(true),
			first: `{"templateID":"/","network":{}}`,
			retry: `{"templateID":"/","network":{}}`, wantRetryStatus: http.StatusConflict,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			client := redisutils.SetupContainerInstance(t)
			source := ldtestdata.DataSource()
			source.Update(source.Flag(featureflags.APIIdempotencyRoutes.Key()).ValueForAll(ldvalue.CopyArbitraryValue(map[string]bool{"POST /v2/sandboxes": true})))
			flags, err := featureflags.NewClientWithDatasource(source)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, flags.Close(context.WithoutCancel(t.Context()))) })
			team := &types.Team{
				Team: &dbtypes.Team{ID: uuid.New()},
				ProjectSettings: dbtypes.ProjectSettings{
					SandboxSettings: dbtypes.SandboxSettings{DefaultAllowPublicTraffic: test.projectDefault, DefaultExposeLocalhostPorts: test.projectLocal},
				},
			}
			r := gin.New()
			r.Use(func(c *gin.Context) { auth.SetTeamInfoForTest(t, c, team) })
			r.Use(sharedmiddleware.RequestTimeout(time.Minute), idempotency.Middleware(client, flags))
			store := &APIStore{}
			r.POST("/v2/sandboxes", func(c *gin.Context) {
				store.PostV2Sandboxes(c, api.PostV2SandboxesParams{})
			})

			var original string
			for i, body := range []string{test.first, test.retry} {
				if i == 1 && test.retryLocal != nil {
					team.ProjectSettings.SandboxSettings.DefaultExposeLocalhostPorts = test.retryLocal
				}
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/sandboxes", strings.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Idempotency-Key", "samerequest")
				w := httptest.NewRecorder()
				r.ServeHTTP(w, req)
				if i == 0 {
					require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
					require.Contains(t, w.Body.String(), "Invalid template reference")
					original = w.Body.String()
				} else {
					require.Equal(t, test.wantRetryStatus, w.Code, w.Body.String())
					if test.wantRetryStatus == http.StatusBadRequest {
						require.Equal(t, original, w.Body.String())
					} else {
						require.Contains(t, w.Body.String(), "idempotency_request_mismatch")
					}
				}
			}
			keys, _, err := client.Scan(t.Context(), 0, "api:idempotency:"+team.ID.String()+":*", 10).Result()
			require.NoError(t, err)
			require.Len(t, keys, 1)
			require.True(t, client.HExists(t.Context(), keys[0], "response").Val())
		})
	}
}

func TestPostV2SandboxesRetriesSafeFailures(t *testing.T) {
	t.Parallel()
	client := redisutils.SetupInstance(t)
	source := ldtestdata.DataSource()
	source.Update(source.Flag(featureflags.APIIdempotencyRoutes.Key()).ValueForAll(ldvalue.CopyArbitraryValue(map[string]bool{"POST /v2/sandboxes": true})))
	flags, err := featureflags.NewClientWithDatasource(source)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, flags.Close(context.WithoutCancel(t.Context()))) })
	team := &types.Team{Team: &dbtypes.Team{ID: uuid.New(), Slug: "test-team"}}
	db := testutils.SetupDatabase(t)
	cache := templatecache.NewTemplateCache(db.SqlcClient, client)
	t.Cleanup(func() { require.NoError(t, cache.Close(context.WithoutCancel(t.Context()))) })
	failedDB := testutils.SetupDatabase(t)
	failedCache := templatecache.NewTemplateCache(failedDB.SqlcClient, redisutils.SetupInstance(t))
	t.Cleanup(func() { require.NoError(t, failedCache.Close(context.WithoutCancel(t.Context()))) })
	require.NoError(t, failedDB.SqlcClient.Close())
	store := &APIStore{templateCache: failedCache}
	r := gin.New()
	r.Use(func(c *gin.Context) { auth.SetTeamInfoForTest(t, c, team) })
	r.Use(sharedmiddleware.RequestTimeout(time.Minute), idempotency.Middleware(client, flags))
	r.POST("/v2/sandboxes", func(c *gin.Context) { store.PostV2Sandboxes(c, api.PostV2SandboxesParams{}) })
	request := func(key string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/sandboxes", strings.NewReader(`{"templateID":"missing"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", key)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)

		return w
	}
	failed := request("key")
	require.Equal(t, http.StatusInternalServerError, failed.Code, failed.Body.String())
	assert.Equal(t, "true", failed.Header().Get(apierrors.ShouldRetryHeader))
	store.templateCache = cache
	retried := request("key")
	require.Equal(t, http.StatusNotFound, retried.Code, retried.Body.String())
	assert.Equal(t, "false", retried.Header().Get(apierrors.ShouldRetryHeader))
	store.templateCache = failedCache
	replayed := request("key")
	assert.Equal(t, retried.Code, replayed.Code)
	assert.Equal(t, retried.Body.String(), replayed.Body.String())
	assert.Equal(t, "false", replayed.Header().Get(apierrors.ShouldRetryHeader))
	fresh := request("newkey")
	assert.Equal(t, http.StatusInternalServerError, fresh.Code, fresh.Body.String())
}

func TestCreateFingerprintKeepsAnInheritedLocalhostDefaultBesideTheRequest(t *testing.T) {
	t.Parallel()

	request := sandboxes.CreateSandboxRequest{TemplateID: "base", Key: "inv-1"}
	tests := []struct {
		name             string
		projectLocalhost *bool
		setsLocalhost    bool
		want             any
	}{
		{name: "no project default is the request", want: request},
		{name: "an inherited default sits beside the request", projectLocalhost: new(false), want: inheritedLocalhostFingerprint{Request: request, InheritedExposeLocalhostPorts: false}},
		{name: "a changed inherited default changes the fingerprint", projectLocalhost: new(true), want: inheritedLocalhostFingerprint{Request: request, InheritedExposeLocalhostPorts: true}},
		{name: "a request that sets the field is the request", projectLocalhost: new(true), setsLocalhost: true, want: request},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			team := &types.Team{
				Team:            &dbtypes.Team{ID: uuid.New()},
				ProjectSettings: dbtypes.ProjectSettings{SandboxSettings: dbtypes.SandboxSettings{DefaultExposeLocalhostPorts: test.projectLocalhost}},
			}
			assert.Equal(t, test.want, createFingerprint(team, request, test.setsLocalhost))
		})
	}
}

// A retry that a client sent before the workload fields existed must still
// match its first attempt, so a request without them encodes exactly as
// before. A request that names a workload is a different request.
func TestCreateFingerprintOfARequestWithoutWorkloadIsUnchanged(t *testing.T) {
	t.Parallel()

	team := &types.Team{Team: &dbtypes.Team{ID: uuid.New()}}
	request := sandboxes.CreateSandboxRequest{TemplateID: "base", Key: "inv-1"}

	encoded, err := json.Marshal(createFingerprint(team, request, false))
	require.NoError(t, err)
	//nolint:testifylint // the fingerprint hashes these exact bytes, so JSON equivalence is not enough
	assert.Equal(t, `{"Key":"inv-1","TemplateID":"base","Timeout":0,"Metadata":null,"EnvVars":null,"AllowInternetAccess":null,"AllowPublicTraffic":null,"CPUCount":null,"MemoryMB":null,"AutoPause":null,"AutoPauseMemory":null,"AutoResume":null,"PausedRetention":null,"Network":null,"IAMTokens":null,"VolumeMounts":null}`, string(encoded))

	request.WorkloadType = "batch"
	request.WorkloadID = "job-1"
	request.WorkloadRevision = "7"
	withWorkload, err := json.Marshal(createFingerprint(team, request, false))
	require.NoError(t, err)
	assert.NotEqual(t, string(encoded), string(withWorkload))
	assert.Contains(t, string(withWorkload), `"WorkloadType":"batch","WorkloadID":"job-1","WorkloadRevision":"7"`)
}
