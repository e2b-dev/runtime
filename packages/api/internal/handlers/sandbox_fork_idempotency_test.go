package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	snapshotcache "github.com/e2b-dev/infra/packages/api/internal/cache/snapshots"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/middleware/idempotency"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	apiutils "github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	sharedmiddleware "github.com/e2b-dev/infra/packages/shared/pkg/middleware"
	redisutils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	sharedutils "github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

const forkIdempotencyTeamHeader = "X-Fork-Test-Team"

// forkIdempotencyBackend counts every orchestrator call the fork handler makes.
type forkIdempotencyBackend struct {
	forks         map[uuid.UUID]orchestrator.ForkCheckpoint
	mu            sync.Mutex
	sourceGone    bool
	getErr        error
	checkpointErr error
	// checkpointGate, when set, holds every checkpoint until it is closed.
	checkpointGate    chan struct{}
	checkpointStarted chan struct{}
	failFork          func(call int32) bool

	gets        atomic.Int32
	checkpoints atomic.Int32
	creates     atomic.Int32
}

func (b *forkIdempotencyBackend) set(update func(*forkIdempotencyBackend)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	update(b)
}

func (b *forkIdempotencyBackend) GetSandbox(context.Context, uuid.UUID, string) (sandbox.Sandbox, error) {
	b.gets.Add(1)
	b.mu.Lock()
	defer b.mu.Unlock()
	switch {
	case b.getErr != nil:
		return sandbox.Sandbox{}, b.getErr
	case b.sourceGone:
		return sandbox.Sandbox{}, sandbox.ErrNotFound
	}

	return sandbox.Sandbox{State: sandbox.StateRunning, TemplateID: "base", EnvdVersion: sharedutils.MinEnvdVersionForSnapshot}, nil
}

func (b *forkIdempotencyBackend) CreateForkCheckpoint(_ context.Context, teamID uuid.UUID, _ string) (orchestrator.ForkCheckpoint, error) {
	b.checkpoints.Add(1)
	b.mu.Lock()
	gate, started, err := b.checkpointGate, b.checkpointStarted, b.checkpointErr
	b.mu.Unlock()
	if started != nil {
		close(started)
	}
	if gate != nil {
		<-gate
	}

	return b.forks[teamID], err
}

func (b *forkIdempotencyBackend) CreateSandbox(ctx context.Context, sandboxID, _ string, team *authtypes.Team, fetch orchestrator.SandboxDataFetcher, _, _ time.Time, _ time.Duration, isResume, _ bool, _ sandbox.CreationMetadata, _ ...orchestrator.CreateOption) (sandbox.Sandbox, *api.APIError) {
	call := b.creates.Add(1)
	if isResume {
		return sandbox.Sandbox{}, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "a fork must not resume"}
	}
	data, apiErr := fetch(ctx)
	if apiErr != nil {
		return sandbox.Sandbox{}, apiErr
	}
	expected := b.forks[team.ID]
	if data.Build.ID != expected.BuildID || data.BaseTemplateID != expected.EnvID || data.TemplateID != expected.EnvID {
		return sandbox.Sandbox{}, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "unexpected fork origin"}
	}
	b.mu.Lock()
	failFork := b.failFork
	b.mu.Unlock()
	if failFork != nil && failFork(call) {
		return sandbox.Sandbox{}, &api.APIError{Code: http.StatusTooManyRequests, ClientMsg: "concurrent sandbox limit reached"}
	}

	return sandbox.Sandbox{
		SandboxID:       sandboxID,
		ClientID:        "client",
		BaseTemplateID:  data.BaseTemplateID,
		EnvdVersion:     sharedutils.MinEnvdVersionForSnapshot,
		EnvdAccessToken: new("token-" + sandboxID),
		NodeID:          "node",
	}, nil
}

func (b *forkIdempotencyBackend) counts() [3]int32 {
	return [3]int32{b.gets.Load(), b.checkpoints.Load(), b.creates.Load()}
}

type forkIdempotencyHarness struct {
	primaryFork queries.GetForkBuildParams
	t           *testing.T
	backend     *forkIdempotencyBackend
	store       *APIStore
	router      *gin.Engine
	sourceID    string
}

func newForkIdempotencyHarness(t *testing.T, routeEnabled bool) *forkIdempotencyHarness {
	t.Helper()

	client := redisutils.SetupInstance(t)
	source := ldtestdata.DataSource()
	source.Update(source.Flag(featureflags.APIIdempotencyRoutes.Key()).ValueForAll(ldvalue.CopyArbitraryValue(map[string]bool{"POST /sandboxes/:sandboxID/fork": routeEnabled})))
	flags, err := featureflags.NewClientWithDatasource(source)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, flags.Close(context.WithoutCancel(t.Context()))) })

	db := testutils.SetupDatabase(t)
	cache := snapshotcache.NewSnapshotCache(db.SqlcClient, client)
	t.Cleanup(func() { require.NoError(t, cache.Close(context.WithoutCancel(t.Context()))) })

	h := &forkIdempotencyHarness{
		t:        t,
		backend:  &forkIdempotencyBackend{forks: make(map[uuid.UUID]orchestrator.ForkCheckpoint)},
		sourceID: InstanceIDPrefix + id.Generate(),
	}
	tokens, err := sandbox.NewAccessTokenGenerator("test-seed")
	require.NoError(t, err)
	h.store = &APIStore{
		sqlcDB:                db.SqlcClient,
		featureFlags:          flags,
		accessTokenGenerator:  tokens,
		forkBackendOverride:   h.backend,
		createBackendOverride: h.backend,
		snapshotCache:         cache,
		templateSpawnCounter:  apiutils.NewTemplateSpawnCounter(t.Context(), time.Hour, db.SqlcClient),
	}

	teams := map[string]*authtypes.Team{}
	for _, name := range []string{"a", "b"} {
		team := minimalTeamInfo()
		team.Limits.SandboxConcurrency = 10
		team.ID = testutils.CreateTestTeam(t, db)
		teams[name] = team

		// Seed the backend's result separately so the source lookup can
		// still exercise the missing-sandbox path.
		baseID := testutils.CreateTestTemplate(t, db, team.ID)
		sourceID := InstanceIDPrefix + id.Generate()
		forkID, buildID := testutils.CreateTestForkCheckpoint(t, db, team.ID, baseID, sourceID)
		key := queries.GetForkBuildParams{ForkEnvID: forkID, BuildID: buildID, TeamID: team.ID, SandboxID: sourceID}
		ready, err := db.SqlcClient.GetForkBuild(t.Context(), key)
		require.NoError(t, err)

		// A newer resume point must not change the build used for these children.
		testutils.UpsertTestSnapshot(t, t.Context(), db, id.Generate(), sourceID, team.ID, baseID)
		h.backend.forks[team.ID] = orchestrator.ForkCheckpoint{
			EnvID: forkID, BuildID: buildID, Build: &ready,
		}
		if name == "a" {
			h.primaryFork = key
		}
	}

	h.router = gin.New()
	h.router.Use(func(c *gin.Context) {
		team := teams[c.GetHeader(forkIdempotencyTeamHeader)]
		if team == nil {
			team = teams["a"]
		}
		auth.SetTeamInfoForTest(t, c, team)
	})
	h.router.Use(sharedmiddleware.RequestTimeout(time.Minute), idempotency.Middleware(client, flags))
	h.router.POST("/sandboxes/:sandboxID/fork", func(c *gin.Context) {
		h.store.PostSandboxesSandboxIDFork(c, c.Param("sandboxID"), api.PostSandboxesSandboxIDForkParams{})
	})

	return h
}

func (h *forkIdempotencyHarness) path() string {
	return "/sandboxes/" + h.sourceID + "/fork"
}

func (h *forkIdempotencyHarness) post(target, body, key string, headers ...string) *httptest.ResponseRecorder {
	h.t.Helper()

	req := httptest.NewRequestWithContext(h.t.Context(), http.MethodPost, target, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	w := httptest.NewRecorder()
	h.router.ServeHTTP(w, req)

	return w
}

func requireForkReplay(t *testing.T, original, retry *httptest.ResponseRecorder) {
	t.Helper()

	require.Equal(t, original.Code, retry.Code, retry.Body.String())
	require.Equal(t, original.Body.Bytes(), retry.Body.Bytes())
	assert.Equal(t, original.Header().Get("Content-Type"), retry.Header().Get("Content-Type"))
	assert.Equal(t, original.Header().Values(apierrors.ShouldRetryHeader), retry.Header().Values(apierrors.ShouldRetryHeader))
}

func requireForkIdempotencyConflict(t *testing.T, w *httptest.ResponseRecorder, errorCode, shouldRetry string) {
	t.Helper()

	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	assert.Contains(t, w.Body.String(), `"error_code":"`+errorCode+`"`)
	assert.Equal(t, shouldRetry, w.Header().Get(apierrors.ShouldRetryHeader))
}

func decodeForkResults(t *testing.T, w *httptest.ResponseRecorder) (sandboxIDs []string, failures int) {
	t.Helper()

	var results []api.SandboxForkResult
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &results))
	for _, result := range results {
		if result.Sandbox != nil {
			sandboxIDs = append(sandboxIDs, result.Sandbox.SandboxID)

			continue
		}
		require.NotNil(t, result.Error)
		failures++
	}

	return sandboxIDs, failures
}

func TestCreateRejectsPrivateForkID(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	start := &coreCreateStart{}
	store, team, db, baseID, _ := newCoreCreateStoreWithDB(t, start)
	sourceID := InstanceIDPrefix + id.Generate()
	envID, buildID := testutils.CreateTestForkCheckpoint(t, db, team.ID, baseID, sourceID)
	build, err := db.SqlcClient.GetForkBuild(ctx, queries.GetForkBuildParams{
		ForkEnvID: envID, TeamID: team.ID, SandboxID: sourceID, BuildID: buildID,
	})
	require.NoError(t, err)

	// A successful child start must not make its private build reusable.
	child, apiErr := store.startSandboxFromBuild(ctx, team, createSandboxParams{}, sandboxSource{
		envID: envID, build: &build, forkConfig: &orchestrator.ForkConfig{},
	})
	require.Nil(t, apiErr)
	require.Equal(t, envID, child.BaseTemplateID)
	require.Equal(t, buildID, start.data.Build.ID)

	for _, ref := range []string{envID, id.WithTag(envID, id.DefaultTag), id.WithTag(envID, buildID.String())} {
		_, _, checkErr := store.checkTemplate(ctx, team, ref)
		require.NotNil(t, checkErr, ref)
		assert.Equal(t, http.StatusNotFound, checkErr.Code, ref)

		_, createErr := store.createSandbox(ctx, team, createSandboxParams{NewSandbox: api.NewSandbox{TemplateID: ref}})
		require.NotNil(t, createErr, ref)
		assert.Equal(t, http.StatusNotFound, createErr.Code, ref)
	}
	assert.Equal(t, 1, start.calls)
}

func TestTemplateRoutesRejectPrivateForkID(t *testing.T) {
	t.Parallel()

	f := newListFixture(t)
	forkID, _ := testutils.CreateTestForkCheckpoint(t, f.db, f.teamID, f.base, id.Generate())
	path := "/templates/" + forkID
	for _, teamID := range []uuid.UUID{f.teamID, testutils.CreateTestTeam(t, f.db)} {
		get, ctx := newTeamRequest(t, teamID, http.MethodGet, path)
		f.api.GetTemplatesTemplateID(ctx, forkID, api.GetTemplatesTemplateIDParams{})
		require.Equal(t, http.StatusNotFound, get.Code)

		tags, ctx := newTeamRequest(t, teamID, http.MethodGet, path+"/tags")
		f.api.GetTemplatesTemplateIDTags(ctx, forkID)
		require.Equal(t, http.StatusNotFound, tags.Code)

		remove, ctx := newTeamRequest(t, teamID, http.MethodDelete, path)
		f.api.DeleteTemplatesTemplateID(ctx, forkID)
		require.Equal(t, http.StatusNotFound, remove.Code)
	}
}

func TestForkReturnsSharedEnvironmentID(t *testing.T) {
	t.Parallel()

	h := newForkIdempotencyHarness(t, true)
	body := `{"count":2}`
	resp := h.post(h.path(), body, "siblings")
	require.Equal(t, http.StatusCreated, resp.Code)
	var results []api.SandboxForkResult
	require.NoError(t, json.Unmarshal(resp.Body.Bytes(), &results))
	require.Len(t, results, 2)
	for _, child := range results {
		require.NotNil(t, child.Sandbox)
		assert.Equal(t, h.primaryFork.ForkEnvID, child.Sandbox.TemplateID)
	}
	assert.NotEqual(t, results[0].Sandbox.SandboxID, results[1].Sandbox.SandboxID)
	requireForkReplay(t, resp, h.post(h.path(), body, "siblings"))
	require.Equal(t, [3]int32{1, 1, 2}, h.backend.counts())
}

// GetSandbox reports a bare sandbox. Checkpoint admission can observe newer
// settings and those are the ones the child must inherit.
func TestForkInheritsCheckpointSettings(t *testing.T) {
	t.Parallel()

	h := newForkIdempotencyHarness(t, true)
	start := &coreCreateStart{}
	h.store.createBackendOverride = start
	config := orchestrator.ForkConfig{
		Metadata:            map[string]string{"task": "test"},
		AllowInternetAccess: new(false),
		Network: &types.SandboxNetworkConfig{
			Ingress: &types.SandboxNetworkIngressConfig{AllowPublicAccess: new(false), ExposeLocalhostPorts: new(false)},
			Egress: &types.SandboxNetworkEgressConfig{
				AllowedAddresses: []string{"example.com"},
				Rules: map[string][]types.SandboxNetworkRule{
					"example.com": {{Transform: &types.SandboxNetworkTransform{Headers: map[string]string{"X-Test": "value"}}}},
				},
			},
		},
		AutoPause:    true,
		AutoResume:   &types.SandboxAutoResumeConfig{Policy: types.SandboxAutoResumeAny, Timeout: 120},
		PausedTTL:    new(time.Hour),
		VolumeMounts: []*types.SandboxVolumeMountConfig{nil, {ID: "vol-1", Name: "data", Path: "/data", Type: "nfs"}},
		Iam:          &types.SandboxIam{Tokens: map[string]types.SandboxIamToken{"test": {Audience: "service", TokenType: "jwt-svid"}}},
	}
	for teamID, checkpoint := range h.backend.forks {
		checkpoint.Config = config
		h.backend.forks[teamID] = checkpoint
	}

	response := h.post(h.path(), `{"timeout":30}`, "inherit")
	require.Equal(t, http.StatusCreated, response.Code)
	children, failed := decodeForkResults(t, response)
	require.Zero(t, failed)
	require.Len(t, children, 1)
	require.Equal(t, 1, start.calls)
	assert.Equal(t, 30*time.Second, start.timeout)
	assert.Equal(t, config.Metadata, start.data.Metadata)
	assert.Equal(t, config.AllowInternetAccess, start.data.AllowInternetAccess)
	assert.Equal(t, config.Network, start.data.Network)
	assert.True(t, start.data.AutoPause)
	assert.Equal(t, config.AutoResume, start.data.AutoResume)
	assert.Equal(t, config.PausedTTL, start.data.PausedTTL)
	assert.Equal(t, config.Iam, start.data.Iam)
	require.Len(t, start.data.VolumeMounts, 1)
	assert.Equal(t, "vol-1", start.data.VolumeMounts[0].GetId())
	assert.Equal(t, "/data", start.data.VolumeMounts[0].GetPath())
	assert.Empty(t, start.data.Workload)
	assert.Nil(t, start.data.NodeID)
	wantToken, err := h.store.accessTokenGenerator.GenerateEnvdAccessToken(children[0])
	require.NoError(t, err)
	require.NotNil(t, start.data.EnvdAccessToken)
	// Keep tokens out of assertion failures.
	childToken := *start.data.EnvdAccessToken == wantToken
	assert.True(t, childToken, "the envd access token must belong to the child")
}

func TestPostSandboxesSandboxIDForkReplaysPartialSuccess(t *testing.T) {
	t.Parallel()
	h := newForkIdempotencyHarness(t, true)
	h.backend.failFork = func(call int32) bool { return call%2 == 0 }

	first := h.post(h.path(), `{"count":4,"timeout":300}`, "partial")
	require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
	assert.NotContains(t, first.Header(), apierrors.ShouldRetryHeader)
	started, failed := decodeForkResults(t, first)
	require.Len(t, started, 2)
	require.Equal(t, 2, failed)
	require.Equal(t, [3]int32{1, 1, 4}, h.backend.counts())

	_, err := h.store.sqlcDB.GetForkBuild(t.Context(), h.primaryFork)
	require.NoError(t, err)

	for name, retry := range map[string]func() *httptest.ResponseRecorder{
		"identical": func() *httptest.ResponseRecorder { return h.post(h.path(), `{"count":4,"timeout":300}`, "partial") },
		"reordered": func() *httptest.ResponseRecorder {
			return h.post(h.path(), "{\n  \"timeout\": 300,\n  \"count\": 4\n}", "partial")
		},
		"ignored field": func() *httptest.ResponseRecorder {
			return h.post(h.path(), `{"count":4,"timeout":300,"ignored":true}`, "partial")
		},
		"another user agent": func() *httptest.ResponseRecorder {
			return h.post(h.path(), `{"count":4,"timeout":300}`, "partial", "User-Agent", "e2b-js-sdk/9.9.9")
		},
	} {
		requireForkReplay(t, first, retry())
		require.Equal(t, [3]int32{1, 1, 4}, h.backend.counts(), name)
	}

	h.backend.set(func(b *forkIdempotencyBackend) { b.sourceGone = true })
	requireForkReplay(t, first, h.post(h.path(), `{"count":4,"timeout":300}`, "partial"))
	require.Equal(t, [3]int32{1, 1, 4}, h.backend.counts())

	gone := h.post(h.path(), `{"count":4,"timeout":300}`, "after-source-gone")
	require.Equal(t, http.StatusNotFound, gone.Code, gone.Body.String())
}

func TestPostSandboxesSandboxIDForkKeepsKeyWhenEveryForkFails(t *testing.T) {
	t.Parallel()
	h := newForkIdempotencyHarness(t, true)
	h.backend.failFork = func(int32) bool { return true }

	first := h.post(h.path(), `{"count":3}`, "allfailed")
	require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
	started, failed := decodeForkResults(t, first)
	require.Empty(t, started)
	require.Equal(t, 3, failed)

	h.backend.set(func(b *forkIdempotencyBackend) { b.failFork = nil })
	requireForkReplay(t, first, h.post(h.path(), `{"count":3}`, "allfailed"))
	require.Equal(t, [3]int32{1, 1, 3}, h.backend.counts())
	_, err := h.store.sqlcDB.GetForkBuild(t.Context(), h.primaryFork)
	require.NoError(t, err)
}

func TestPostSandboxesSandboxIDForkRejectsChangedRequest(t *testing.T) {
	t.Parallel()
	h := newForkIdempotencyHarness(t, true)

	first := h.post(h.path(), `{"count":2,"timeout":300}`, "changed")
	require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
	want := h.backend.counts()

	otherSource := InstanceIDPrefix + id.Generate()
	for name, retry := range map[string]func() *httptest.ResponseRecorder{
		"count":           func() *httptest.ResponseRecorder { return h.post(h.path(), `{"count":3,"timeout":300}`, "changed") },
		"timeout":         func() *httptest.ResponseRecorder { return h.post(h.path(), `{"count":2,"timeout":600}`, "changed") },
		"omitted timeout": func() *httptest.ResponseRecorder { return h.post(h.path(), `{"count":2}`, "changed") },
		"sandbox": func() *httptest.ResponseRecorder {
			return h.post("/sandboxes/"+otherSource+"/fork", `{"count":2,"timeout":300}`, "changed")
		},
		"client id form": func() *httptest.ResponseRecorder {
			return h.post("/sandboxes/"+h.sourceID+"-client/fork", `{"count":2,"timeout":300}`, "changed")
		},
		"query": func() *httptest.ResponseRecorder {
			return h.post(h.path()+"?count=2", `{"count":2,"timeout":300}`, "changed")
		},
	} {
		requireForkIdempotencyConflict(t, retry(), "idempotency_request_mismatch", "false")
		require.Equal(t, want, h.backend.counts(), name)
	}

	// The fingerprint is the parsed body: an empty body and {} are the same
	// request, but an explicit default count is not normalized away.
	empty := h.post(h.path(), "", "defaults")
	require.Equal(t, http.StatusCreated, empty.Code, empty.Body.String())
	started, _ := decodeForkResults(t, empty)
	require.Len(t, started, 1)
	requireForkReplay(t, empty, h.post(h.path(), `{}`, "defaults"))
	requireForkIdempotencyConflict(t, h.post(h.path(), `{"count":1}`, "defaults"), "idempotency_request_mismatch", "false")
	require.Equal(t, int32(2), h.backend.checkpoints.Load())
}

func TestPostSandboxesSandboxIDForkReportsInProgressDuplicates(t *testing.T) {
	t.Parallel()
	h := newForkIdempotencyHarness(t, true)
	gate, started := make(chan struct{}), make(chan struct{})
	h.backend.set(func(b *forkIdempotencyBackend) { b.checkpointGate, b.checkpointStarted = gate, started })

	owner := make(chan *httptest.ResponseRecorder)
	go func() { owner <- h.post(h.path(), `{"count":2}`, "concurrent") }()
	<-started
	h.backend.set(func(b *forkIdempotencyBackend) { b.checkpointGate, b.checkpointStarted = nil, nil })

	duplicates := make([]*httptest.ResponseRecorder, 4)
	var wg sync.WaitGroup
	for i := range duplicates {
		wg.Go(func() { duplicates[i] = h.post(h.path(), `{"count":2}`, "concurrent") })
	}
	wg.Wait()
	for _, duplicate := range duplicates {
		requireForkIdempotencyConflict(t, duplicate, "idempotency_in_progress", "true")
	}
	require.Equal(t, [3]int32{1, 1, 0}, h.backend.counts())

	close(gate)
	first := <-owner
	require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
	requireForkReplay(t, first, h.post(h.path(), `{"count":2}`, "concurrent"))
	require.Equal(t, [3]int32{1, 1, 2}, h.backend.counts())
}

func TestPostSandboxesSandboxIDForkRetriesFailuresBeforeAnyFork(t *testing.T) {
	t.Parallel()
	for name, failure := range map[string]func(*forkIdempotencyBackend){
		"lookup failure": func(b *forkIdempotencyBackend) { b.getErr = errors.New("store unavailable") },
		"draining":       func(b *forkIdempotencyBackend) { b.checkpointErr = orchestrator.ErrDraining },
		"lost lock":      func(b *forkIdempotencyBackend) { b.checkpointErr = sandbox.ErrLockLost },
		"lifecycle held": func(b *forkIdempotencyBackend) { b.checkpointErr = sandbox.ErrLifecycleHeld },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newForkIdempotencyHarness(t, true)
			h.backend.set(failure)

			failed := h.post(h.path(), `{"count":2}`, "retryable")
			require.Contains(t, []int{http.StatusInternalServerError, http.StatusServiceUnavailable, http.StatusConflict}, failed.Code, failed.Body.String())
			assert.Equal(t, "true", failed.Header().Get(apierrors.ShouldRetryHeader))
			require.Zero(t, h.backend.creates.Load())

			h.backend.set(func(b *forkIdempotencyBackend) { b.getErr, b.checkpointErr = nil, nil })
			retried := h.post(h.path(), `{"count":2}`, "retryable")
			require.Equal(t, http.StatusCreated, retried.Code, retried.Body.String())
			require.Equal(t, int32(2), h.backend.creates.Load())

			h.backend.set(failure)
			requireForkReplay(t, retried, h.post(h.path(), `{"count":2}`, "retryable"))
			require.Equal(t, int32(2), h.backend.creates.Load())
		})
	}
}

func TestPostSandboxesSandboxIDForkKeepsPossiblyCommittedCheckpointFailure(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		err   error
		code  int
		retry string
	}{
		"deadline after checkpoint": {err: status.Error(codes.DeadlineExceeded, "checkpoint"), code: http.StatusInternalServerError},
		"unavailable node":          {err: status.Error(codes.Unavailable, "checkpoint"), code: http.StatusInternalServerError},
		"build status update":       {err: errors.New("error updating build status"), code: http.StatusInternalServerError},
		"checkpoint in progress":    {err: orchestrator.PauseRefusedCheckpointInProgressError{}, code: http.StatusServiceUnavailable},
		"guest agent silent":        {err: orchestrator.PauseRefusedEnvdUnresponsiveError{}, code: http.StatusServiceUnavailable},
		"node busy":                 {err: orchestrator.PauseQueueExhaustedError{}, code: http.StatusServiceUnavailable},
		"disk writes lost":          {err: orchestrator.PauseRefusedDiskWritesLostError{}, code: http.StatusServiceUnavailable},
		"unsupported guest":         {err: orchestrator.PauseUnsupportedError{}, code: http.StatusConflict, retry: "false"},
		"record left mid-checkpoint": {
			err:   &sandbox.InvalidStateTransitionError{CurrentState: sandbox.StateSnapshotting, TargetState: sandbox.StateSnapshotting},
			code:  http.StatusConflict,
			retry: "false",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newForkIdempotencyHarness(t, true)
			h.backend.set(func(b *forkIdempotencyBackend) { b.checkpointErr = test.err })

			failed := h.post(h.path(), `{"count":2}`, "terminal")
			require.Equal(t, test.code, failed.Code, failed.Body.String())
			assert.Equal(t, test.retry, failed.Result().Header.Get(apierrors.ShouldRetryHeader))

			h.backend.set(func(b *forkIdempotencyBackend) { b.checkpointErr = nil })
			requireForkReplay(t, failed, h.post(h.path(), `{"count":2}`, "terminal"))
			require.Equal(t, [3]int32{1, 1, 0}, h.backend.counts())

			fresh := h.post(h.path(), `{"count":2}`, "terminal-fresh")
			require.Equal(t, http.StatusCreated, fresh.Code, fresh.Body.String())
			require.Equal(t, [3]int32{2, 2, 2}, h.backend.counts())
		})
	}
}

func TestPostSandboxesSandboxIDForkClassifiesSnapshotLookup(t *testing.T) {
	t.Parallel()
	h := newForkIdempotencyHarness(t, true)
	working := h.store.snapshotCache
	failedDB := testutils.SetupDatabase(t)
	failing := snapshotcache.NewSnapshotCache(failedDB.SqlcClient, redisutils.SetupInstance(t))
	t.Cleanup(func() { require.NoError(t, failing.Close(context.WithoutCancel(t.Context()))) })
	require.NoError(t, failedDB.SqlcClient.Close())
	h.store.snapshotCache = failing
	h.backend.set(func(b *forkIdempotencyBackend) { b.sourceGone = true })

	failed := h.post(h.path(), `{"count":2}`, "lookup")
	require.Equal(t, http.StatusInternalServerError, failed.Code, failed.Body.String())
	assert.Equal(t, "true", failed.Header().Get(apierrors.ShouldRetryHeader))

	h.store.snapshotCache = working
	notFound := h.post(h.path(), `{"count":2}`, "lookup")
	require.Equal(t, http.StatusNotFound, notFound.Code, notFound.Body.String())
	assert.Equal(t, "false", notFound.Header().Get(apierrors.ShouldRetryHeader))

	h.store.snapshotCache = failing
	requireForkReplay(t, notFound, h.post(h.path(), `{"count":2}`, "lookup"))
	requireForkIdempotencyConflict(t, h.post(h.path(), `{"count":3}`, "lookup"), "idempotency_request_mismatch", "false")
	require.Equal(t, int32(2), h.backend.gets.Load())

	fresh := h.post(h.path(), `{"count":2}`, "lookup-fresh")
	require.Equal(t, http.StatusInternalServerError, fresh.Code, fresh.Body.String())
	require.Equal(t, int32(3), h.backend.gets.Load())

	// NotFound is returned by checkpoint admission before starting a transition.
	h.backend.set(func(b *forkIdempotencyBackend) { b.sourceGone, b.checkpointErr = false, sandbox.ErrNotFound })
	afterCheckpoint := h.post(h.path(), `{"count":2}`, "lookup-after-checkpoint")
	require.Equal(t, http.StatusInternalServerError, afterCheckpoint.Code, afterCheckpoint.Body.String())
	assert.Equal(t, "true", afterCheckpoint.Result().Header.Get(apierrors.ShouldRetryHeader))
	h.store.snapshotCache = working
	h.backend.set(func(b *forkIdempotencyBackend) { b.checkpointErr = nil })
	retried := h.post(h.path(), `{"count":2}`, "lookup-after-checkpoint")
	require.Equal(t, http.StatusCreated, retried.Code, retried.Body.String())
}

func TestPostSandboxesSandboxIDForkReplaysValidationError(t *testing.T) {
	t.Parallel()
	h := newForkIdempotencyHarness(t, true)

	invalid := h.post(h.path(), `{"count":0}`, "invalid")
	require.Equal(t, http.StatusBadRequest, invalid.Code, invalid.Body.String())
	assert.Equal(t, "false", invalid.Header().Get(apierrors.ShouldRetryHeader))
	requireForkReplay(t, invalid, h.post(h.path(), `{"count":0}`, "invalid"))
	require.Equal(t, [3]int32{0, 0, 0}, h.backend.counts())
}

func TestPostSandboxesSandboxIDForkMalformedBodyRetryHint(t *testing.T) {
	t.Parallel()
	h := newForkIdempotencyHarness(t, true)

	failed := h.post(h.path(), `{"count":`, "malformed")
	require.Equal(t, http.StatusBadRequest, failed.Code)
	assert.Equal(t, "false", failed.Result().Header.Get(apierrors.ShouldRetryHeader))
	assert.Equal(t, [3]int32{}, h.backend.counts())

	corrected := h.post(h.path(), `{"count":1}`, "malformed")
	require.Equal(t, http.StatusCreated, corrected.Code, corrected.Body.String())
}

func TestPostSandboxesSandboxIDForkWithoutIdempotencyExecutesEveryRequest(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		enabled bool
		key     string
	}{
		"route disabled": {enabled: false, key: "ignored"},
		"no key":         {enabled: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newForkIdempotencyHarness(t, test.enabled)

			first := h.post(h.path(), `{"count":2}`, test.key)
			second := h.post(h.path(), `{"count":2}`, test.key)
			for _, w := range []*httptest.ResponseRecorder{first, second} {
				require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
				assert.NotContains(t, w.Header(), apierrors.ShouldRetryHeader)
			}
			require.NotEqual(t, first.Body.String(), second.Body.String())
			require.Equal(t, [3]int32{2, 2, 4}, h.backend.counts())
		})
	}
}

func TestPostSandboxesSandboxIDForkScopesKeysToTeam(t *testing.T) {
	t.Parallel()
	h := newForkIdempotencyHarness(t, true)

	teamA := h.post(h.path(), `{"count":2}`, "shared", forkIdempotencyTeamHeader, "a")
	require.Equal(t, http.StatusCreated, teamA.Code, teamA.Body.String())

	teamB := h.post(h.path(), `{"count":2}`, "shared", forkIdempotencyTeamHeader, "b")
	require.Equal(t, http.StatusCreated, teamB.Code, teamB.Body.String())
	require.NotEqual(t, teamA.Body.String(), teamB.Body.String())
	require.Equal(t, [3]int32{2, 2, 4}, h.backend.counts())

	requireForkReplay(t, teamA, h.post(h.path(), `{"count":2}`, "shared", forkIdempotencyTeamHeader, "a"))
	requireForkReplay(t, teamB, h.post(h.path(), `{"count":2}`, "shared", forkIdempotencyTeamHeader, "b"))

	fresh := h.post(h.path(), `{"count":2}`, "other", forkIdempotencyTeamHeader, "a")
	require.Equal(t, http.StatusCreated, fresh.Code, fresh.Body.String())
	require.Equal(t, [3]int32{3, 3, 6}, h.backend.counts())
}

func TestForkRefusesMismatchedCheckpoint(t *testing.T) {
	t.Parallel()
	for _, reason := range []string{"team", "build", "cluster", "missing fork env", "build owner"} {
		t.Run(reason, func(t *testing.T) {
			t.Parallel()
			h := newForkIdempotencyHarness(t, true)
			for teamID, checkpoint := range h.backend.forks {
				switch reason {
				case "team":
					checkpoint.Build.TeamID = new(uuid.New())
				case "build":
					checkpoint.BuildID = uuid.New()
				case "build owner":
					checkpoint.Build.EnvID = new(id.Generate())
				case "missing fork env":
					checkpoint.EnvID = ""
				case "cluster":
					checkpoint.ClusterID = uuid.New()
				}
				h.backend.forks[teamID] = checkpoint
			}

			resp := h.post(h.path(), "{}", "mismatch")
			require.Equal(t, http.StatusInternalServerError, resp.Code)
			assert.Zero(t, h.backend.creates.Load())
		})
	}
}
