//go:build linux

package sandbox

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/peerclient"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd/prefetch"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

const testBlockSize = 4096

// buildTestHeader assembles a header.Header at testBlockSize for the given
// own build ID and raw BuildMap entries (deliberately allowed to overlap,
// since real merged/dedup headers can have overlapping entries across
// layers).
func buildTestHeader(t *testing.T, own uuid.UUID, entries []header.BuildMap) *header.Header {
	t.Helper()

	mapping, err := header.NewMapping(testBlockSize, entries)
	require.NoError(t, err)

	return &header.Header{
		Metadata: &header.Metadata{
			BlockSize: testBlockSize,
			BuildId:   own,
		},
		Mapping: mapping,
	}
}

func TestBuildDiffMemoryPrefetchMapping(t *testing.T) {
	t.Parallel()

	own := uuid.New()
	other := uuid.New()

	t.Run("selects only own-build blocks and excludes other builds", func(t *testing.T) {
		t.Parallel()

		h := buildTestHeader(t, own, []header.BuildMap{
			{Offset: 0, Length: testBlockSize, BuildId: own},
			{Offset: 2 * testBlockSize, Length: testBlockSize, BuildId: other},
			{Offset: 3 * testBlockSize, Length: testBlockSize, BuildId: own},
		})

		got := buildDiffMemoryPrefetchMapping(h)

		require.NotNil(t, got)
		assert.Equal(t, []uint64{0, 3}, got.Indices, "only own-BuildId blocks, offset order")
		assert.Equal(t, int64(testBlockSize), got.BlockSize)
	})

	t.Run("dedups a block index covered by multiple own-build entries", func(t *testing.T) {
		t.Parallel()

		// Simulates a merged header where the same block offset is covered by
		// more than one BuildMap entry attributed to this build (e.g.
		// overlapping ranges folded in across layers): block index 1 is
		// covered by both own entries below and must be counted once. The
		// trailing base entry makes this a diff (layered on a base), not a full
		// image.
		h := buildTestHeader(t, own, []header.BuildMap{
			{Offset: 0, Length: 2 * testBlockSize, BuildId: own},             // blocks 0, 1
			{Offset: testBlockSize, Length: 2 * testBlockSize, BuildId: own}, // blocks 1, 2
			{Offset: 5 * testBlockSize, Length: testBlockSize, BuildId: other},
		})

		got := buildDiffMemoryPrefetchMapping(h)

		require.NotNil(t, got)
		assert.Equal(t, []uint64{0, 1, 2}, got.Indices, "each block index counted exactly once")
	})

	t.Run("full image with no base layer (base/build template) returns nil", func(t *testing.T) {
		t.Parallel()

		// Every block owned by this build's own ID and no distinct base layer:
		// a base/build template, not a pause diff. Prefetching all of it would
		// pull the whole template image, so it must be skipped.
		h := buildTestHeader(t, own, []header.BuildMap{
			{Offset: 0, Length: 3 * testBlockSize, BuildId: own},
		})

		assert.Nil(t, buildDiffMemoryPrefetchMapping(h))
	})

	t.Run("nil header returns nil", func(t *testing.T) {
		t.Parallel()

		assert.Nil(t, buildDiffMemoryPrefetchMapping(nil))
	})

	t.Run("nil metadata returns nil", func(t *testing.T) {
		t.Parallel()

		assert.Nil(t, buildDiffMemoryPrefetchMapping(&header.Header{Metadata: nil}))
	})

	t.Run("zero block size returns nil", func(t *testing.T) {
		t.Parallel()

		h := &header.Header{Metadata: &header.Metadata{BlockSize: 0, BuildId: own}}
		assert.Nil(t, buildDiffMemoryPrefetchMapping(h))
	})

	t.Run("empty diff (no own-build entries) returns nil", func(t *testing.T) {
		t.Parallel()

		h := buildTestHeader(t, own, []header.BuildMap{
			{Offset: 0, Length: testBlockSize, BuildId: other},
		})

		assert.Nil(t, buildDiffMemoryPrefetchMapping(h))
	})

	t.Run("empty mapping returns nil", func(t *testing.T) {
		t.Parallel()

		h := buildTestHeader(t, own, nil)
		assert.Nil(t, buildDiffMemoryPrefetchMapping(h))
	})
}

func TestPostCopyRestorePrefetch(t *testing.T) {
	t.Parallel()

	const page = header.HugepageSize
	own := uuid.New()
	entries := []header.BuildMap{
		{Offset: 0, Length: page, BuildId: uuid.New()},
		{Offset: page, Length: 126 * page, BuildId: own},
	}
	wantDiff := make([]int64, 126)
	for i := range wantDiff {
		wantDiff[i] = int64(i+1) * page
	}
	h := buildTestHeader(t, own, entries)
	h.Metadata.BlockSize = page

	td := ldtestdata.DataSource()
	td.Update(td.Flag(featureflags.ResumePrefetchSourceFlag.Key()).Variations(ldvalue.String("off"), ldvalue.String("both")).
		FallthroughVariationIndex(0).
		VariationIndexForKey(featureflags.TeamKind, "existing", 1).
		VariationIndexForKey(featureflags.TeamKind, "uncapped", 1))
	td.Update(td.Flag(featureflags.ResumeLastCyclePrefetchMaxMiBFlag.Key()).Variations(ldvalue.Int(0), ldvalue.Int(2), ldvalue.Int(-1)).
		FallthroughVariationIndex(0).
		VariationIndexForKey(featureflags.TeamKind, "existing", 1).
		VariationIndexForKey(featureflags.TeamKind, "uncapped", 2))
	flags, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() { _ = flags.Close(context.WithoutCancel(t.Context())) })

	factory := planeFactory(t, nil)
	factory.featureFlags = flags
	sandboxID := uuid.NewString()

	// Run restores in order. They share the sandbox ID, factory and flag updates.
	check := func(name, team string, init *metadata.MemoryPrefetchMapping, want []int64, opts ...ResumeOption) {
		t.Helper()
		restore := func(t *testing.T) {
			t.Helper()
			log := &eventLog{}
			plane, _ := servingPlane(log)
			handler := &prefaultBackend{Handler: newPlaneHandler(log), ready: make(chan struct{})}
			plane.memory = func() (uffd.Handler, error) { return handler, nil }
			factory.WithDataPlane(plane)

			// Hold the restore before Firecracker until the prefetch goroutines settle.
			gate := make(chan struct{})
			tmpl := newPlaneTemplate(nil)
			tmpl.rootfsAfter = gate
			if init != nil {
				tmpl.meta.Prefetch = &metadata.Prefetch{Memory: init}
			}
			mem := &prefetchMemfile{header: h, pending: true, release: make(chan struct{})}
			close(mem.release)
			runtime := sandboxtypes.RuntimeMetadata{SandboxID: sandboxID, TemplateID: "tmpl", TeamID: team}
			ctx := featureflags.AddToContext(t.Context(), featureflags.TeamContext(team),
				featureflags.SandboxContext(sandboxID), featureflags.DeploymentEnvironmentContext("test"))
			done := make(chan error, 1)
			go func() {
				_, err := factory.ResumeSandbox(ctx, admissionTemplate{Template: tmpl, memfile: mem},
					NewConfig(Config{Vcpu: 1}), runtime, time.Time{}, time.Time{}, nil, opts...)
				done <- err
			}()
			synctest.Wait()
			if init.Count() > 0 {
				assert.Equal(t, []int64{0}, mem.offsets, "the diff waits for init prefault")
			} else {
				assert.ElementsMatch(t, want, mem.offsets, "fetch-only reads need no ready guest")
			}
			close(handler.ready)
			synctest.Wait()
			assert.ElementsMatch(t, want, mem.offsets)
			assert.Equal(t, int64(init.Count()), handler.copied.Load(), "only init writes to the guest")
			for _, background := range mem.background {
				assert.True(t, background)
			}
			close(gate)
			require.ErrorIs(t, <-done, errStopBeforeFirecracker)
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, restore)
		})
	}

	postCopy := []ResumeOption{WithVMPaused(), WithPostCopyRestore(&peerclient.CheckpointProvider{})}
	empty := &metadata.MemoryPrefetchMapping{BlockSize: page}
	init := &metadata.MemoryPrefetchMapping{Indices: []uint64{0}, BlockSize: page}
	wantWithInit := append([]int64{0}, wantDiff[:125]...)
	check("missing migration flag defaults to 250 MiB", "canary", nil, wantDiff[:125], postCopy...)
	check("empty init map still fetches changed pages", "canary", empty, wantDiff[:125], postCopy...)
	check("init prefault finishes before changed pages", "canary", init, wantWithInit, postCopy...)

	migrationCap := td.Flag(featureflags.MigrationCheckpointPrefetchMaxMiBFlag.Key()).
		Variations(ldvalue.Int(250), ldvalue.Int(100), ldvalue.Int(0), ldvalue.Int(-1)).
		FallthroughVariationIndex(0).
		VariationIndexForKey(featureflags.TeamKind, "smaller-cap", 1).
		VariationIndexForKey(featureflags.TeamKind, "uncapped", 3)
	td.Update(migrationCap)
	check("team migration cap limits reads to 100 MiB", "smaller-cap", nil, wantDiff[:50], postCopy...)
	check("negative migration cap keeps only init", "uncapped", init, []int64{0}, postCopy...)

	check("retained restore respects team opt-out", "canary", nil, nil, WithVMPaused())
	before := retainedPrefetchRuns(t)
	check("retained restore uses the team cap", "existing", nil, []int64{page}, WithVMPaused())
	assert.Equal(t, before+1, retainedPrefetchRuns(t), "a paused retained restore must be distinguishable from a migration")
	check("later resume respects team opt-out", "canary", nil, nil)
	check("ordinary resume keeps team cap", "existing", nil, []int64{page})
	check("ordinary resume keeps unlimited reads", "uncapped", nil, wantDiff)

	td.Update(migrationCap.VariationIndexForKey(featureflags.SandboxKind, sandboxID, 2))
	check("zero cap skips all reads without an init map", "canary", nil, nil, postCopy...)
	check("zero cap keeps init when present", "canary", init, []int64{0}, postCopy...)
}

func retainedPrefetchRuns(t *testing.T) uint64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, testMetricReader.Collect(t.Context(), &rm))
	var runs uint64
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "orchestrator.sandbox.uffd.prefetch.mapping_blocks" {
				continue
			}
			for _, dp := range m.Data.(metricdata.Histogram[int64]).DataPoints {
				paused, _ := dp.Attributes.Value("restore_paused")
				postCopy, ok := dp.Attributes.Value("post_copy")
				if paused.AsBool() && ok && !postCopy.AsBool() {
					runs += dp.Count
				}
			}
		}
	}

	return runs
}

func TestSelectResumePrefetch(t *testing.T) {
	t.Parallel()

	cases := []struct {
		source          string
		init, lastCycle bool
	}{
		{"off", false, false},
		{"init", true, false},
		{"last-cycle", false, true},
		{"both", true, true},
		{"", true, false},        // unknown -> init (default)
		{"garbage", true, false}, // unknown -> init (default)
	}
	for _, c := range cases {
		i, f := selectResumePrefetch(c.source)
		assert.Equalf(t, c.init, i, "useInit for source %q", c.source)
		assert.Equalf(t, c.lastCycle, f, "useLastCycle for source %q", c.source)
	}
}

func TestCapResumePrefetch(t *testing.T) {
	t.Parallel()

	const bs = int64(2 * 1024 * 1024)
	// 5 blocks == 10 MiB.
	m := &metadata.MemoryPrefetchMapping{Indices: []uint64{0, 1, 2, 3, 4}, BlockSize: bs}

	t.Run("uncapped passes through unchanged", func(t *testing.T) {
		t.Parallel()
		assert.Same(t, m, capResumePrefetch(m, -1))
	})

	t.Run("cap larger than the set passes through unchanged", func(t *testing.T) {
		t.Parallel()
		assert.Same(t, m, capResumePrefetch(m, 100))
	})

	t.Run("cap truncates to the earliest blocks in offset order", func(t *testing.T) {
		t.Parallel()
		got := capResumePrefetch(m, 6) // 6 MiB / 2 MiB = 3 blocks
		require.NotNil(t, got)
		assert.Equal(t, []uint64{0, 1, 2}, got.Indices)
		assert.Equal(t, bs, got.BlockSize)
		assert.Equal(t, []uint64{0, 1, 2, 3, 4}, m.Indices, "original mapping is not mutated")
	})

	t.Run("zero cap truncates to an empty set", func(t *testing.T) {
		t.Parallel()
		got := capResumePrefetch(m, 0)
		require.NotNil(t, got)
		assert.Empty(t, got.Indices, "0 MiB keeps no blocks; everything demand-faults")
		assert.Equal(t, bs, got.BlockSize)
	})

	t.Run("nil mapping stays nil", func(t *testing.T) {
		t.Parallel()
		assert.Nil(t, capResumePrefetch(nil, 4))
	})

	t.Run("unknown block size passes through unchanged", func(t *testing.T) {
		t.Parallel()
		z := &metadata.MemoryPrefetchMapping{Indices: []uint64{0, 1}, BlockSize: 0}
		assert.Same(t, z, capResumePrefetch(z, 1))
	})
}

// TestBuildDiffMemoryPrefetchMappingUnalignedEntry pins the fix for a dedup
// entry aligned to a smaller granule than Metadata.BlockSize that straddles a
// block boundary: enumerating by block index must record every block the entry
// covers, not just the first. BlockSize is 8192 while the own-build entry
// (offset 4096, length 8192) spans bytes 4096–12287 — blocks 0 and 1 — so
// byte-stepping from the unaligned offset would drop block 1.
func TestBuildDiffMemoryPrefetchMappingUnalignedEntry(t *testing.T) {
	t.Parallel()

	own := uuid.New()
	other := uuid.New()

	mapping, err := header.NewMapping(4096, []header.BuildMap{
		{Offset: 0, Length: 4096, BuildId: other}, // base layer, so this reads as a diff
		{Offset: 4096, Length: 8192, BuildId: own},
	})
	require.NoError(t, err)

	h := &header.Header{
		Metadata: &header.Metadata{BlockSize: 8192, BuildId: own},
		Mapping:  mapping,
	}

	got := buildDiffMemoryPrefetchMapping(h)
	require.NotNil(t, got)
	assert.Equal(t, []uint64{0, 1}, got.Indices, "the tail block of a cross-boundary entry must not be dropped")
	assert.Equal(t, int64(8192), got.BlockSize)
}

// prefetchMemfile is a memfile whose node-local diff is pending or not. It
// records whether each prefetch read reached it as a background read.
type prefetchMemfile struct {
	block.ReadonlyDevice

	header  *header.Header
	pending bool
	release chan struct{}

	mu         sync.Mutex
	offsets    []int64
	background []bool
}

func (m *prefetchMemfile) NodeLocalDiffPending() bool { return m.pending }

func (m *prefetchMemfile) Header() *header.Header { return m.header }

func (m *prefetchMemfile) BlockSize() int64 {
	if m.header != nil {
		return int64(m.header.Metadata.BlockSize)
	}

	return testBlockSize
}

func (m *prefetchMemfile) Slice(ctx context.Context, off, length int64) ([]byte, error) {
	m.mu.Lock()
	m.offsets = append(m.offsets, off)
	m.background = append(m.background, storage.IsBackgroundRead(ctx))
	m.mu.Unlock()
	<-m.release

	return zeroPrefetchPage[:length], nil
}

var zeroPrefetchPage = make([]byte, header.HugepageSize)

// prefaultBackend installs every page an init prefetch copies.
type prefaultBackend struct {
	uffd.Handler

	ready  chan struct{}
	copied atomic.Int64
}

func (b *prefaultBackend) Ready() chan struct{} { return b.ready }

func (b *prefaultBackend) Prefault(context.Context, int64, []byte) (bool, error) {
	b.copied.Add(1)

	return true, nil
}

// The resume prefetch of a memfile still copied from its peer reads it in the
// background, through the init trace's prefault and the fetch-only last-cycle
// run alike, so neither is taken for a guest's fault. Every other memfile is
// prefetched as before.
func TestResumePrefetchReadsPendingNodeLocalMemoryInBackground(t *testing.T) {
	t.Parallel()

	log, err := logger.NewDevelopmentLogger()
	require.NoError(t, err)
	ff, err := featureflags.NewClient("", "", "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ff.Close(context.WithoutCancel(t.Context())) })

	for _, pending := range []bool{true, false} {
		for _, prefault := range []bool{true, false} {
			synctest.Test(t, func(t *testing.T) {
				memfile := &prefetchMemfile{pending: pending, release: make(chan struct{})}
				backend := &prefaultBackend{ready: make(chan struct{})}
				close(backend.ready)
				ctx := resumePrefetchContext(t.Context(), memfile)
				p := prefetch.New(log, memfile, backend, &metadata.MemoryPrefetchMapping{Indices: []uint64{0, 1, 2}, BlockSize: testBlockSize}, ff)
				p.Prefault = prefault
				done := make(chan error, 1)
				go func() { done <- p.Start(ctx) }()
				synctest.Wait()
				assert.Len(t, memfile.background, 3, "both resume paths can fetch all three pages concurrently")
				close(memfile.release)
				require.NoError(t, <-done)
				require.Len(t, memfile.background, 3)
				for _, background := range memfile.background {
					assert.Equal(t, pending, background)
				}
			})
		}
	}
}

type heldPrefetchMemfile struct {
	*prefetchMemfile

	started  chan struct{}
	canceled chan struct{}
}

func (m *heldPrefetchMemfile) Slice(ctx context.Context, off, length int64) ([]byte, error) {
	close(m.started)
	select {
	case <-ctx.Done():
		close(m.canceled)
		<-m.release

		return nil, ctx.Err()
	case <-m.release:
		return m.prefetchMemfile.Slice(ctx, off, length)
	}
}

func TestPostCopyRestoreFailureWaitsForPrefetch(t *testing.T) {
	t.Parallel()

	own := uuid.New()
	h := buildTestHeader(t, own, []header.BuildMap{
		{Offset: 0, Length: testBlockSize, BuildId: uuid.New()},
		{Offset: testBlockSize, Length: testBlockSize, BuildId: own},
	})
	plane, _ := servingPlane(&eventLog{})
	factory := planeFactory(t, plane)
	td := ldtestdata.DataSource()
	td.Update(td.Flag(featureflags.MigrationCheckpointPrefetchMaxMiBFlag.Key()).ValueForAll(ldvalue.Int(1)))
	flags, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() { _ = flags.Close(context.WithoutCancel(t.Context())) })
	factory.featureFlags = flags

	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		tmpl := newPlaneTemplate(nil)
		tmpl.rootfsAfter = gate
		mem := &heldPrefetchMemfile{
			prefetchMemfile: &prefetchMemfile{header: h, pending: true, release: make(chan struct{})},
			started:         make(chan struct{}),
			canceled:        make(chan struct{}),
		}
		runtime := sandboxtypes.RuntimeMetadata{SandboxID: uuid.NewString(), TemplateID: "tmpl", TeamID: "demo"}
		done := make(chan error, 1)
		go func() {
			_, err := factory.ResumeSandbox(t.Context(), admissionTemplate{Template: tmpl, memfile: mem},
				NewConfig(Config{Vcpu: 1}), runtime, time.Time{}, time.Time{}, nil, WithVMPaused(), WithPostCopyRestore(&peerclient.CheckpointProvider{}))
			done <- err
		}()

		synctest.Wait()
		select {
		case <-mem.started:
		default:
			assert.Fail(t, "last-cycle prefetch did not start before the restore failed")
		}
		close(gate)

		synctest.Wait()
		select {
		case <-mem.canceled:
		default:
			assert.Fail(t, "failed restore did not cancel the active prefetch read")
		}
		select {
		case <-done:
			close(mem.release)
			require.Fail(t, "restore returned while its prefetch read still held the memfile")
		default:
		}

		close(mem.release)
		require.ErrorIs(t, <-done, errStopBeforeFirecracker)
	})
}

// mappingPrefaulter is a backend that takes the init mapping itself.
type mappingPrefaulter struct {
	*uffd.NoopMemory

	err       error
	warmCache bool
	mappings  []*metadata.MemoryPrefetchMapping
}

func (m *mappingPrefaulter) PrefaultMapping(_ context.Context, mapping *metadata.MemoryPrefetchMapping) (bool, error) {
	m.mappings = append(m.mappings, mapping)

	return m.warmCache, m.err
}

func TestHandOverInitPrefault(t *testing.T) {
	t.Parallel()

	mapping := &metadata.MemoryPrefetchMapping{Indices: []uint64{3, 1}, BlockSize: testBlockSize}
	log := logger.NewNopLogger()

	t.Run("backend without the interface keeps the per-page prefault", func(t *testing.T) {
		t.Parallel()

		handedOver, warmCache := handOverInitPrefault(t.Context(), log, uffd.NewNoopMemory(0, testBlockSize), mapping)
		assert.False(t, handedOver)
		assert.False(t, warmCache)
	})

	t.Run("backend that takes the list gets it once and says whether to warm the cache", func(t *testing.T) {
		t.Parallel()

		b := &mappingPrefaulter{NoopMemory: uffd.NewNoopMemory(0, testBlockSize), warmCache: true}
		handedOver, warmCache := handOverInitPrefault(t.Context(), log, b, mapping)
		assert.True(t, handedOver)
		assert.True(t, warmCache)
		require.Len(t, b.mappings, 1)
		assert.Same(t, mapping, b.mappings[0])

		b = &mappingPrefaulter{NoopMemory: uffd.NewNoopMemory(0, testBlockSize)}
		handedOver, warmCache = handOverInitPrefault(t.Context(), log, b, mapping)
		assert.True(t, handedOver)
		assert.False(t, warmCache, "a backend that fetches for itself")
	})

	t.Run("a refusal leaves the prefault to the caller", func(t *testing.T) {
		t.Parallel()

		b := &mappingPrefaulter{NoopMemory: uffd.NewNoopMemory(0, testBlockSize), err: assert.AnError, warmCache: true}
		handedOver, warmCache := handOverInitPrefault(t.Context(), log, b, mapping)
		assert.False(t, handedOver)
		assert.False(t, warmCache, "a refused list warms nothing: the caller prefaults")
		assert.Len(t, b.mappings, 1)
	})
}

// The sandbox's own pass over the init mapping runs when nobody took the
// list, runs fetch-only after a hand-over when the backend asked for the
// cache to be warmed, and is skipped after a hand-over when it did not.
func TestInitPrefetchPassWanted(t *testing.T) {
	t.Parallel()

	cases := map[string]struct {
		handedOver, warmCache bool
		want                  bool
	}{
		"no hand-over: the pass prefaults":              {handedOver: false, warmCache: false, want: true},
		"handed over, cache warmed alongside":           {handedOver: true, warmCache: true, want: true},
		"handed over, the backend fetches for itself":   {handedOver: true, warmCache: false, want: false},
		"no hand-over, whatever a refused backend said": {handedOver: false, warmCache: true, want: true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, initPrefetchPassWanted(tc.handedOver, tc.warmCache))
		})
	}
}
