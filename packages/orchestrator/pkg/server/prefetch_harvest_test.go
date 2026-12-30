//go:build linux

package server

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	sbxtemplate "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// TestClampHarvestTimeoutMs locks the floor that protects the harvest from a
// misconfigured zero/negative timeout flag, which would otherwise yield an
// already-expired context that silently skips every harvest.
func TestClampHarvestTimeoutMs(t *testing.T) {
	t.Parallel()

	require.Equal(t, minHarvestTimeoutMs, clampHarvestTimeoutMs(0), "zero is floored")
	require.Equal(t, minHarvestTimeoutMs, clampHarvestTimeoutMs(-100), "negative is floored")
	require.Equal(t, minHarvestTimeoutMs, clampHarvestTimeoutMs(minHarvestTimeoutMs), "at the floor")
	require.Equal(t, minHarvestTimeoutMs+1, clampHarvestTimeoutMs(minHarvestTimeoutMs+1), "just above the floor is kept")
	require.Equal(t, 60000, clampHarvestTimeoutMs(60000), "the default is kept")
}

// --- fakes for the harvest orchestration ----------------------------------

type fakeHarvestInstance struct {
	data     block.PrefetchData
	dataErr  error
	stopErr  error
	closeErr error
	stopped  bool
	closed   bool
}

func (f *fakeHarvestInstance) MemoryPrefetchData(context.Context) (block.PrefetchData, error) {
	return f.data, f.dataErr
}

func (f *fakeHarvestInstance) Stop(context.Context) error {
	f.stopped = true

	return f.stopErr
}

func (f *fakeHarvestInstance) Close(context.Context) error {
	f.closed = true

	return f.closeErr
}

type fakeHarvestResumer struct {
	inst       harvestInstance
	err        error
	called     bool
	gotRuntime sandboxtypes.RuntimeMetadata
	gotConfig  *sandbox.Config
	// gotEnvdVersion is the envd version the throwaway was given for its gate.
	gotEnvdVersion string
	// onResume runs while the throwaway is being brought up, standing in for
	// anything that touches the live source concurrently.
	onResume func()
}

func (f *fakeHarvestResumer) ResumeForHarvest(_ context.Context, _ sbxtemplate.Template, config *sandbox.Config, runtime sandboxtypes.RuntimeMetadata, _, _ time.Time, envdVersion string) (harvestInstance, error) {
	f.called = true
	f.gotEnvdVersion = envdVersion
	f.gotRuntime = runtime
	f.gotConfig = config
	if f.onResume != nil {
		f.onResume()
	}
	if f.err != nil {
		return nil, f.err
	}

	return f.inst, nil
}

type fakeHarvestTemplates struct {
	getErr      error
	updateErr   error
	updated     bool
	updatedMeta metadata.Template

	// pins and releases must balance: a pin the harvest never releases keeps the
	// template resident for the life of the process.
	pins     int
	releases int
}

func (f *fakeHarvestTemplates) GetTemplatePinned(context.Context, string, bool, bool, ...sbxtemplate.GetTemplateOpts) (sbxtemplate.Template, func(), error) {
	if f.getErr != nil {
		return nil, func() {}, f.getErr
	}

	f.pins++

	return nil, func() { f.releases++ }, nil
}

func (f *fakeHarvestTemplates) UpdateMetadata(_ context.Context, _ string, meta metadata.Template) error {
	f.updated = true
	f.updatedMeta = meta

	return f.updateErr
}

type fakeHarvestUpload struct {
	err    error
	called bool
	onWait func(context.Context)
}

func (f *fakeHarvestUpload) Wait(ctx context.Context) error {
	f.called = true
	if f.onWait != nil {
		f.onWait(ctx)
	}

	return f.err
}

// harvestProbe wires a prefetchHarvester to fakes, defaulting to the happy path
// (resume succeeds, a 2-block trace, all collaborators succeed). Each test tweaks
// one field before calling run.
type harvestProbe struct {
	h        *prefetchHarvester
	resumer  *fakeHarvestResumer
	inst     *fakeHarvestInstance
	tmpls    *fakeHarvestTemplates
	upload   *fakeHarvestUpload
	released bool

	uploadCalled bool
	uploadErr    error
	acquireErr   error

	// last is the full result of the most recent run, so tests can assert the
	// phase durations the metrics are recorded from.
	last harvestRun
}

func newHarvestProbe() *harvestProbe {
	p := &harvestProbe{
		inst: &fakeHarvestInstance{
			data: block.PrefetchData{
				BlockEntries: map[uint64]block.PrefetchBlockEntry{
					1: {Index: 1, Order: 1},
					2: {Index: 2, Order: 2},
				},
				BlockSize: 2 << 20,
			},
		},
		tmpls:  &fakeHarvestTemplates{},
		upload: &fakeHarvestUpload{},
	}
	p.resumer = &fakeHarvestResumer{inst: p.inst}
	p.h = &prefetchHarvester{
		resumer:   p.resumer,
		templates: p.tmpls,
		uploadMetadata: func(context.Context, metadata.Template, storage.ObjectMetadata) error {
			p.uploadCalled = true

			return p.uploadErr
		},
		acquire: func(context.Context) error { return p.acquireErr },
		release: func() { p.released = true },
	}

	return p
}

func (p *harvestProbe) run(ctx context.Context, consume bool) (int, harvestOutcome, error) {
	res, err := p.h.run(ctx, testHarvestSandbox(), metadata.Template{}, p.upload, "build-1", storage.ObjectMetadata{}, consume)
	p.last = res

	return res.pages, res.outcome, err
}

func testHarvestSandbox() *sandbox.Sandbox {
	return &sandbox.Sandbox{
		Metadata: &sandbox.Metadata{
			// A volume mount on the source sandbox, so TestHarvestRun_ThrowawayIdentity
			// can assert the throwaway resumes with it suppressed (DenyEgress blocks the
			// NFS mount /init would otherwise attempt).
			Config: sandbox.NewConfig(sandbox.Config{
				VolumeMounts: []sandbox.VolumeMountConfig{{Name: "vol-1"}},
			}),
			// BuildID deliberately differs from the harvest's buildID ("build-1")
			// so TestHarvestRun_ThrowawayIdentity catches a regression to it.
			Runtime: sandboxtypes.RuntimeMetadata{SandboxID: "sandbox-1", TeamID: "team-1", BuildID: "original-build", TemplateID: "tmpl-1"},
		},
	}
}

// harvestAttemptsForTeam reads the harvest attempts counter's points for one
// team. The reader is process-wide and the suite is parallel, so a test owns
// only the points carrying a team id nobody else uses.
func harvestAttemptsForTeam(t *testing.T, teamID string) []metricdata.DataPoint[int64] {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, testMetricReader.Collect(t.Context(), &rm))

	var out []metricdata.DataPoint[int64]
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != string(telemetry.PauseResumePrefetchHarvestAttempts) {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok, "%s is not an int64 sum", m.Name)
			for _, dp := range sum.DataPoints {
				if v, ok := dp.Attributes.Value("team.id"); ok && v.AsString() == teamID {
					out = append(out, dp)
				}
			}
		}
	}

	return out
}

// harvestTeamID mints a team id for one test run. The counter is cumulative
// across the binary, including repeated runs of the same test, so the id that
// scopes a test's points has to be new every run.
func harvestTeamID(name string) string {
	return "team-" + name + "-" + uuid.NewString()
}

// harvestTeamSandbox is testHarvestSandbox owned by one team, so the harvest
// metrics it records are the test's alone.
func harvestTeamSandbox(teamID string) *sandbox.Sandbox {
	sbx := testHarvestSandbox()
	sbx.Runtime.TeamID = teamID

	return sbx
}

// A snapshot taken over an unresponsive guest agent is only ever resumed
// without memory, so the harvest is skipped before it tracks work or detaches:
// nothing is outstanding when the call returns, and the one attempt counted
// says why.
func TestHarvestResumePrefetchAsync_SkipsAnUnresponsiveGuestSnapshot(t *testing.T) {
	t.Parallel()

	teamID := harvestTeamID("harvest-skip-marked")
	s := &Server{info: &service.ServiceInfo{}, featureFlags: harvestFlagClient(t)}
	res := &snapshotResult{
		meta:       metadata.Template{}.MarkEnvdUnresponsive(true),
		rootfsDiff: &build.NoDiff{},
	}

	s.harvestResumePrefetchAsync(t.Context(), harvestTeamSandbox(teamID), res, "build-1", storage.ObjectMetadata{}, harvestSourcePause)
	require.Zero(t, s.info.OutstandingWork(), "a skipped harvest tracks no work")
	points := harvestAttemptsForTeam(t, teamID)
	require.Len(t, points, 1, "exactly one attempt is counted")
	assert.Equal(t, int64(1), points[0].Value)
	assert.Equal(t, map[string]string{
		"result":  string(harvestGuestUnresponsive),
		"path":    string(harvestSourcePause),
		"team.id": teamID,
	}, attrsAsMap(t, points[0].Attributes))
}

// The skip is conditional on the mark: the same call for a snapshot whose
// agent answered schedules the harvest as tracked work, which waits on the
// snapshot's seal, and the attempt it then counts is not the skip.
func TestHarvestResumePrefetchAsync_HarvestsAnUnmarkedSnapshot(t *testing.T) {
	t.Parallel()

	teamID := harvestTeamID("harvest-unmarked")
	ff := harvestFlagClient(t)
	synctest.Test(t, func(t *testing.T) {
		s := &Server{info: &service.ServiceInfo{}, featureFlags: ff}
		// A seal that settles only when the test says so keeps the harvest off the
		// factory: it blocks on the seal, then books the failed seal and ends.
		seal := utils.NewSetOnce[build.Diff]()
		res := &snapshotResult{meta: metadata.Template{}, rootfsDiff: build.NewDeferredDiff("rootfs", 4096, seal)}

		s.harvestResumePrefetchAsync(t.Context(), harvestTeamSandbox(teamID), res, "build-1", storage.ObjectMetadata{}, harvestSourcePause)
		synctest.Wait()
		require.Equal(t, int64(1), s.info.OutstandingWork(), "an unmarked snapshot schedules the harvest")
		require.Empty(t, harvestAttemptsForTeam(t, teamID), "nothing is counted while the harvest waits on the seal")

		require.NoError(t, seal.SetError(build.ErrDeferredSealFailed))
		synctest.Wait()
		require.Zero(t, s.info.OutstandingWork())
		points := harvestAttemptsForTeam(t, teamID)
		require.Len(t, points, 1)
		assert.Equal(t, map[string]string{
			"result":  string(harvestSkipped),
			"path":    string(harvestSourcePause),
			"team.id": teamID,
		}, attrsAsMap(t, points[0].Attributes), "the harvest ran to its attempt and was not the guest_unresponsive skip")
	})
}

// TestHarvestRun_ConsumePersistsAndReaps: with consume on and a non-empty trace,
// the harvest reaps the throwaway, updates local metadata, waits for the upload,
// and re-uploads the enriched metadata remotely.
func TestHarvestRun_ConsumePersistsAndReaps(t *testing.T) {
	t.Parallel()

	p := newHarvestProbe()
	pages, outcome, err := p.run(t.Context(), true)

	require.NoError(t, err)
	require.Equal(t, harvestSuccess, outcome)
	require.Equal(t, 2, pages)
	require.True(t, p.resumer.called)
	require.True(t, p.inst.stopped && p.inst.closed, "throwaway must be reaped")
	require.True(t, p.released, "start slot must be released")
	require.True(t, p.upload.called, "must wait for the in-flight upload before persisting")
	require.True(t, p.tmpls.updated, "local metadata must be updated")
	require.NotNil(t, p.tmpls.updatedMeta.Prefetch, "persisted metadata must carry the mapping")
	require.Equal(t, 2, p.tmpls.updatedMeta.Prefetch.Memory.Count(), "the persisted mapping must hold the harvested blocks")
	require.True(t, p.uploadCalled, "remote metadata must be re-uploaded")
	require.Equal(t, 1, p.tmpls.pins, "the throwaway runs off the template, so it must be pinned")
	require.Equal(t, p.tmpls.pins, p.tmpls.releases, "the template pin must be released")
}

// TestHarvestRun_ThrowawayIdentity checks the throwaway resume runtime: it is
// tagged with the resumed pause-snapshot build (buildID), not the original
// sandbox's build, and gets a distinct prefetch-harvest- SandboxID so it never
// collides with the original in the sandbox map.
func TestHarvestRun_ThrowawayIdentity(t *testing.T) {
	t.Parallel()

	p := newHarvestProbe()
	_, _, err := p.run(t.Context(), true)

	require.NoError(t, err)
	require.Equal(t, "build-1", p.resumer.gotRuntime.BuildID, "throwaway must use the resumed snapshot build, not the original sandbox's")
	require.Equal(t, "prefetch-harvest-sandbox-1", p.resumer.gotRuntime.SandboxID)
	require.Equal(t, "team-1", p.resumer.gotRuntime.TeamID)
	require.Equal(t, "tmpl-1", p.resumer.gotRuntime.TemplateID)
	require.NotNil(t, p.resumer.gotConfig)
	require.Nil(t, p.resumer.gotConfig.VolumeMounts,
		"throwaway must resume with volume mounts suppressed so /init does not attempt the (DenyEgress-blocked) NFS mount")
}

// TestHarvestRun_ThrowawayInheritsTheSourceEnvdVersion: the throwaway's init gate is
// given the source handle's envd version, which a live upgrade may have moved past the
// cloned config's baked one, and nothing when the source knows no better.
func TestHarvestRun_ThrowawayInheritsTheSourceEnvdVersion(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		delivered string
	}{
		{name: "an upgraded source", delivered: "0.10.0"},
		{name: "a source with nothing to inherit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			p := newHarvestProbe()
			sbx := testHarvestSandbox()
			if tc.delivered != "" {
				sbx.MarkEnvdDelivered(tc.delivered)
			}
			_, err := p.h.run(t.Context(), sbx, metadata.Template{}, p.upload, "build-1", storage.ObjectMetadata{}, true)
			require.NoError(t, err)
			require.Equal(t, tc.delivered, p.resumer.gotEnvdVersion)
		})
	}
}

// TestHarvestRun_ThrowawayNetworkIsASnapshot: the throwaway resumes from its
// own copy of the network config, taken under the source's lock, so an egress
// Update landing on the live source while the throwaway starts (the in-place
// case: the source keeps running) neither reaches the throwaway nor races it.
func TestHarvestRun_ThrowawayNetworkIsASnapshot(t *testing.T) {
	t.Parallel()

	p := newHarvestProbe()
	source := testHarvestSandbox()
	source.Config.SetNetworkEgress(&orchestrator.SandboxNetworkEgressConfig{AllowedDomains: []string{"before.example"}})
	p.resumer.onResume = func() {
		source.Config.SetNetworkEgress(&orchestrator.SandboxNetworkEgressConfig{AllowedDomains: []string{"after.example"}})
	}

	res, err := p.h.run(t.Context(), source, metadata.Template{}, p.upload, "build-1", storage.ObjectMetadata{}, false)
	require.NoError(t, err)
	require.Equal(t, harvestSuccess, res.outcome)

	got := p.resumer.gotConfig
	require.NotNil(t, got)
	require.NotSame(t, source.Config.Network, got.Network, "throwaway must not share the live network config")
	require.Equal(t, []string{"before.example"}, got.GetNetworkEgress().GetAllowedDomains(), "throwaway keeps the egress it was started with")
	require.Equal(t, []string{"after.example"}, source.Config.GetNetworkEgress().GetAllowedDomains(), "the live source still takes the update")
	require.Equal(t, []string{"vol-1"}, mountNames(source.Config.VolumeMounts), "suppressing the throwaway's mounts must not touch the source")
}

func mountNames(mounts []sandbox.VolumeMountConfig) []string {
	names := make([]string, 0, len(mounts))
	for _, m := range mounts {
		names = append(names, m.Name)
	}

	return names
}

// TestHarvestRun_NoConsumePersistsNothing: with consume off, the harvest still
// resumes/reaps and reports the trace size, but writes no metadata (write-side
// gate — see design Decision 7).
func TestHarvestRun_NoConsumePersistsNothing(t *testing.T) {
	t.Parallel()

	p := newHarvestProbe()
	pages, outcome, err := p.run(t.Context(), false)

	require.NoError(t, err)
	require.Equal(t, harvestSuccess, outcome)
	require.Equal(t, 2, pages, "trace is still measured")
	require.True(t, p.inst.stopped && p.inst.closed, "throwaway must be reaped")
	require.True(t, p.released)
	require.False(t, p.upload.called, "no upload wait when not consuming")
	require.False(t, p.tmpls.updated, "no local metadata write when not consuming")
	require.False(t, p.uploadCalled, "no remote metadata write when not consuming")
}

// TestHarvestRun_EmptyTracePersistsNothing: an empty trace yields a nil mapping,
// so nothing is persisted even with consume on.
func TestHarvestRun_EmptyTracePersistsNothing(t *testing.T) {
	t.Parallel()

	p := newHarvestProbe()
	p.inst.data = block.PrefetchData{BlockEntries: map[uint64]block.PrefetchBlockEntry{}, BlockSize: 0}

	pages, outcome, err := p.run(t.Context(), true)

	require.NoError(t, err)
	require.Equal(t, harvestSuccess, outcome, "an empty trace is still a successful harvest")
	require.Zero(t, pages)
	require.True(t, p.inst.stopped && p.inst.closed, "throwaway must be reaped")
	require.False(t, p.tmpls.updated)
	require.False(t, p.uploadCalled)
}

// TestHarvestRun_ResumeErrorAbortsCleanly: a resume failure returns an error,
// reaps nothing (no instance), and still releases the slot.
func TestHarvestRun_ResumeErrorAbortsCleanly(t *testing.T) {
	t.Parallel()

	p := newHarvestProbe()
	p.resumer.err = errors.New("resume boom")

	_, outcome, err := p.run(t.Context(), true)

	require.Error(t, err)
	require.Equal(t, harvestResumeFailed, outcome)
	require.True(t, p.resumer.called)
	require.False(t, p.inst.stopped, "no instance to reap on resume failure")
	require.True(t, p.released, "slot acquired before the resume must still be released")
	require.False(t, p.tmpls.updated)
}

// TestHarvestRun_GetTemplateErrorAbortsCleanly: a template load failure returns
// before any resume; the slot is still released.
func TestHarvestRun_GetTemplateErrorAbortsCleanly(t *testing.T) {
	t.Parallel()

	p := newHarvestProbe()
	p.tmpls.getErr = errors.New("get template boom")

	_, outcome, err := p.run(t.Context(), true)

	require.Error(t, err)
	require.Equal(t, harvestResumeFailed, outcome)
	require.False(t, p.resumer.called, "must not resume if the template can't be loaded")
	require.True(t, p.released)
}

// TestHarvestRun_CollectErrorStillReaps: a failure collecting the trace returns
// an error but still reaps the throwaway (the §6 reap-on-every-path invariant).
func TestHarvestRun_CollectErrorStillReaps(t *testing.T) {
	t.Parallel()

	p := newHarvestProbe()
	p.inst.dataErr = errors.New("collect boom")

	_, outcome, err := p.run(t.Context(), true)

	require.Error(t, err)
	require.Equal(t, harvestCollectFailed, outcome)
	require.True(t, p.inst.stopped && p.inst.closed, "throwaway must be reaped even when collection fails")
	require.True(t, p.released)
	require.False(t, p.tmpls.updated)
	require.Equal(t, p.tmpls.pins, p.tmpls.releases,
		"a pin leaked on the error path keeps the template resident for the life of the process")
}

// TestHarvestRun_AcquireErrorIsSlotTimeout: if no start slot frees up the
// harvest is dropped as slot_timeout (not skipped, which is the seal outcome) —
// nothing is resumed and nothing is released (it never acquired).
func TestHarvestRun_AcquireErrorIsSlotTimeout(t *testing.T) {
	t.Parallel()

	p := newHarvestProbe()
	p.acquireErr = errors.New("at capacity")

	_, outcome, err := p.run(t.Context(), true)

	require.Error(t, err)
	require.Equal(t, harvestSlotTimeout, outcome)
	require.False(t, p.resumer.called)
	require.False(t, p.released, "release must not run when acquire failed")
}

// TestHarvestRun_UploadFailedKeepsLocalSkipsRemote: if the snapshot upload
// failed, the local metadata is still updated (same-node resume can prefetch)
// but the remote re-upload is skipped (the remote build never landed).
func TestHarvestRun_UploadFailedKeepsLocalSkipsRemote(t *testing.T) {
	t.Parallel()

	p := newHarvestProbe()
	p.upload.err = errors.New("upload did not land")

	pages, outcome, err := p.run(t.Context(), true)

	require.NoError(t, err)
	require.Equal(t, harvestSuccess, outcome, "the trace was still harvested")
	require.Equal(t, 2, pages)
	require.True(t, p.upload.called)
	require.True(t, p.tmpls.updated, "local metadata is updated even when the upload failed")
	require.False(t, p.uploadCalled, "remote re-upload is skipped when the snapshot did not land")
}

func TestHarvestRun_CommittedLocalUpdateErrorStillUpdatesRemote(t *testing.T) {
	t.Parallel()

	p := newHarvestProbe()
	p.tmpls.updateErr = fmt.Errorf("directory sync failed: %w", metadata.ErrReplaceCommitted)

	pages, outcome, err := p.run(t.Context(), true)

	require.ErrorIs(t, err, metadata.ErrReplaceCommitted)
	require.Equal(t, harvestSuccess, outcome)
	require.Equal(t, 2, pages)
	require.True(t, p.tmpls.updated)
	require.True(t, p.uploadCalled, "remote metadata should be updated after the local replacement commits")
}

// TestHarvestRun_HarvestDeadlineDoesNotDropTheMapping: the harvest timeout caps
// the slot hold, and the slot is already released by the time the persist runs.
// Its firing during the upload wait must NOT discard a mapping that was fully
// harvested — there is no resource left for the cap to protect.
//
// This is the regression test for the reported bug: before the fix the harvest
// returned success here and persisted nothing, so the pause artifact shipped
// without a prefetch mapping and no log, metric or trace recorded the loss.
func TestHarvestRun_HarvestDeadlineDoesNotDropTheMapping(t *testing.T) {
	t.Parallel()

	p := newHarvestProbe()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// Simulate the harvest deadline firing during the upload wait.
	p.upload.onWait = func(context.Context) { cancel() }

	pages, outcome, err := p.run(ctx, true)

	require.NoError(t, err)
	require.Equal(t, harvestSuccess, outcome)
	require.Equal(t, 2, pages)
	require.True(t, p.upload.called)
	require.True(t, p.tmpls.updated, "the harvest deadline must not discard a harvested mapping")
	require.NotNil(t, p.tmpls.updatedMeta.Prefetch, "the persisted metadata must carry the mapping")
	require.Equal(t, 2, p.tmpls.updatedMeta.Prefetch.Memory.Count())
	require.True(t, p.uploadCalled, "the remote metadata must still be enriched")
}

// TestHarvestRun_PersistDeadlineIsReported: if the upload outlives even the
// persist budget, the metadata is still left untouched — the upload may be
// mid-write — but the drop is reported as its own outcome, with an error, rather
// than counted as a success.
func TestHarvestRun_PersistDeadlineIsReported(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		p := newHarvestProbe()
		p.h.persistBudget = time.Second
		p.upload.onWait = func(ctx context.Context) {
			select {
			case <-ctx.Done():
			case <-time.After(2 * time.Second):
			}
		}

		pages, outcome, err := p.run(t.Context(), true)

		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, harvestPersistDeadline, outcome)
		require.Equal(t, 2, pages, "the trace was harvested — it is the persist that failed")
		require.False(t, p.tmpls.updated, "must not rewrite the metafile while the upload may still be using it")
		require.False(t, p.uploadCalled)
	})
}

// The rewrite is one more writer of the snapshot's files: it ends with the
// snapshot's write window and not with a budget of its own, and none starts
// once the window has ended.
func TestHarvestRun_RewriteEndsAtTheSnapshotDeadline(t *testing.T) {
	t.Parallel()

	t.Run("a rewrite in flight ends with the window", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			// The harvest began this long after the call was received, so
			// less of the window is left than the persist's own budget.
			const late = time.Hour

			p := newHarvestProbe()
			// A storage client reports the context's plain error, not its cause.
			p.h.uploadMetadata = func(ctx context.Context, _ metadata.Template, _ storage.ObjectMetadata) error {
				<-ctx.Done()

				return ctx.Err()
			}
			ctx := withSnapshotDeadline(t.Context())
			time.Sleep(late)

			began := time.Now()
			_, outcome, err := p.run(ctx, true)

			require.Equal(t, snapshotWriteWindow-late, time.Since(began), "the rewrite is counted from the receipt of the call")
			require.ErrorIs(t, err, errSnapshotDeadline)
			require.Equal(t, harvestSuccess, outcome, "the trace was harvested and is kept on the node")
			require.True(t, p.tmpls.updated)
		})
	})

	t.Run("no rewrite after the window", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			// The store would take the write: it does not look at its context.
			p := newHarvestProbe()
			ctx := withSnapshotDeadline(t.Context())
			time.Sleep(snapshotWriteWindow)

			_, outcome, err := p.run(ctx, true)

			require.ErrorIs(t, err, errSnapshotDeadline)
			require.Equal(t, harvestSuccess, outcome, "the trace was harvested and is kept on the node")
			require.True(t, p.tmpls.updated)
			require.False(t, p.uploadCalled, "no rewrite starts once the window has ended")
		})
	})
}

// TestHarvestRun_SlotHoldExcludesTheUploadWait locks the split the harvest
// duration metric depends on: the wait on the snapshot upload is a resource-free
// wait and must land in persistWait, never in the slot hold. Folding it back into
// slotHold is what made "harvests sitting at the timeout" unreadable as a
// node-capacity signal.
func TestHarvestRun_SlotHoldExcludesTheUploadWait(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const slotHold = 10 * time.Millisecond
		const uploadWait = 60 * time.Millisecond

		p := newHarvestProbe()
		p.resumer.onResume = func() { time.Sleep(slotHold) }
		p.upload.onWait = func(context.Context) { time.Sleep(uploadWait) }

		_, outcome, err := p.run(t.Context(), true)

		require.NoError(t, err)
		require.Equal(t, harvestSuccess, outcome)
		assert.True(t, p.last.persistAttempted)
		assert.Equal(t, uploadWait, p.last.persistWait)
		assert.Equal(t, slotHold, p.last.slotHold)
	})
}

// TestHarvestRun_NoPersistAttemptedWhenNothingToWriteFor: with consume off the
// persist never runs, so persistAttempted stays false and no zero-millisecond
// sample is recorded — a spike at zero would bury the real wait distribution.
func TestHarvestRun_NoPersistAttemptedWhenNothingToWriteFor(t *testing.T) {
	t.Parallel()

	p := newHarvestProbe()
	_, outcome, err := p.run(t.Context(), false)

	require.NoError(t, err)
	require.Equal(t, harvestSuccess, outcome)
	require.False(t, p.last.persistAttempted)
	require.Zero(t, p.last.persistWait)
}

// TestHarvestPersistBudgetOutlastsAnUploadAttempt guards against the regression a
// hand-picked number invites: a persist budget shorter than a single upload
// attempt would re-drop the mapping for uploads slower than it — the exact
// failure this change prevents, and it would hit the slowest uploads, whose
// mappings are worth the most. Deriving the budget from the upload's own retry
// budget makes that hold by construction rather than by choosing a value.
func TestHarvestPersistBudgetOutlastsAnUploadAttempt(t *testing.T) {
	t.Parallel()

	require.GreaterOrEqual(t, uploadTotalBudget, uploadTimeout,
		"the persist must outlast a single upload attempt, or slow uploads lose their mapping")
}

// After a checkpoint in place the source runs on, and its disk can grow while
// the harvest copies its configuration.
func TestHarvestCopiesTheConfigOfAGrowingDisk(t *testing.T) {
	t.Parallel()
	sbx := testHarvestSandbox()
	growing := growDiskMeanwhile(t, sbx)
	for range 200 {
		p := newHarvestProbe()
		res, err := p.h.run(t.Context(), sbx, metadata.Template{}, p.upload, "build-1", storage.ObjectMetadata{}, false)
		require.NoError(t, err)
		require.Equal(t, harvestSuccess, res.outcome)
	}
	growing()
	require.Positive(t, sbx.Config.TotalDiskSizeMB)
}
