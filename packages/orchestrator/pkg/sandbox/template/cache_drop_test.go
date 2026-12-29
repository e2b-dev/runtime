//go:build linux

package template

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/jellydator/ttlcache/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	blockmetrics "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block/metrics"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// headerNaming is the header of a later build, whose mapping names buildID
// after that build: only a look at every build of the mapping finds it.
func headerNaming(t *testing.T, buildID uuid.UUID) *header.Header {
	t.Helper()

	later := uuid.New()
	h, err := header.NewHeader(header.NewTemplateMetadata(later, header.PageSize, 2*header.PageSize), []header.BuildMap{
		{Length: header.PageSize, BuildId: later},
		{Offset: header.PageSize, Length: header.PageSize, BuildId: buildID},
	})
	require.NoError(t, err)

	return h
}

// deviceWith is a device as a fetch publishes it, serving h.
func deviceWith(h *header.Header) block.ReadonlyDevice {
	return &Storage{source: build.NewFile(h, nil, build.Memfile, nil, blockmetrics.Metrics{})}
}

// newUnfetchedTemplate is a storage template of key that no fetch has
// touched: none of its devices has resolved.
func newUnfetchedTemplate(t *testing.T, c *Cache, key string) *storageTemplate {
	t.Helper()

	tmpl, err := newTemplateFromStorage(c.config.BuilderConfig, key, nil, nil, nil, blockmetrics.Metrics{}, nil, nil, nil)
	require.NoError(t, err)

	return tmpl
}

func TestReadsBuild(t *testing.T) {
	t.Parallel()

	buildID, other := uuid.New(), uuid.New()
	names, namesOther := headerNaming(t, buildID), headerNaming(t, other)

	// loaded leaves a template's two headers as given; nil has not loaded.
	loaded := func(memfile, rootfs *header.Header) func(*storageTemplate) {
		return func(tmpl *storageTemplate) {
			if memfile != nil {
				_ = tmpl.memfile.SetValue(deviceWith(memfile))
			}
			if rootfs != nil {
				_ = tmpl.rootfs.SetValue(deviceWith(rootfs))
			}
		}
	}
	memfileFailed := func(rootfs *header.Header) func(*storageTemplate) {
		return func(tmpl *storageTemplate) {
			_ = tmpl.memfile.SetError(errors.New("no memfile"))
			loaded(nil, rootfs)(tmpl)
		}
	}
	failed := utils.NewSetOnce[*header.Header]()
	require.NoError(t, failed.SetError(errors.New("no dedup")))

	for _, tc := range []struct {
		name string
		// own makes the template the build's own entry; it is a later
		// snapshot's otherwise.
		own     bool
		fetch   func(tmpl *storageTemplate)
		deduped *utils.SetOnce[*header.Header]
		// How the cache holds the template: retired is pinned and invalidated.
		pinned, retired bool
		want            bool
	}{
		{name: "its own entry is pinned", own: true, fetch: loaded(namesOther, namesOther), pinned: true, want: true},
		{name: "its own entry is retired", own: true, fetch: loaded(namesOther, namesOther), retired: true, want: true},
		{name: "a later snapshot names it and is not pinned", fetch: loaded(names, names)},
		{name: "the memfile header of a pinned later snapshot names it", fetch: loaded(names, namesOther), pinned: true, want: true},
		{name: "the rootfs header of a pinned later snapshot names it", fetch: loaded(namesOther, names), pinned: true, want: true},
		{name: "a header of a retired later snapshot names it", fetch: loaded(names, namesOther), retired: true, want: true},
		{name: "a pinned later snapshot names other builds only", fetch: loaded(namesOther, namesOther), pinned: true},
		{name: "the memfile header of a pinned later snapshot has not loaded", fetch: loaded(nil, namesOther), pinned: true, want: true},
		{name: "the rootfs header of a pinned later snapshot has not loaded", fetch: loaded(namesOther, nil), pinned: true, want: true},
		{name: "the memfile header of a pinned later snapshot failed to load", fetch: memfileFailed(namesOther), pinned: true},
		{name: "the memfile header failed to load and its rootfs header names it", fetch: memfileFailed(names), pinned: true, want: true},
		{name: "the deduped header of a pinned later snapshot is still to come", fetch: loaded(namesOther, namesOther), deduped: utils.NewSetOnce[*header.Header](), pinned: true, want: true},
		{name: "the deduped header of a pinned later snapshot names it", fetch: loaded(namesOther, namesOther), deduped: resolvedHeader(names), pinned: true, want: true},
		{name: "the deduped header of a pinned later snapshot names other builds only", fetch: loaded(namesOther, namesOther), deduped: resolvedHeader(namesOther), pinned: true},
		{name: "the deduped header of a pinned later snapshot failed", fetch: loaded(namesOther, namesOther), deduped: failed, pinned: true},
		{name: "the deduped header of a pinned later snapshot is nil", fetch: loaded(namesOther, namesOther), deduped: resolvedHeader(nil), pinned: true, want: true},
		{name: "the deduped header failed and its memfile header names it", fetch: loaded(names, namesOther), deduped: failed, pinned: true, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			c := newDedupTestCache(t)
			key := other.String()
			if tc.own {
				// A pin is kept under the text its taker gave: here, another
				// spelling of the ID.
				key = strings.ToUpper(buildID.String())
			}
			tmpl := newUnfetchedTemplate(t, c, key)
			tc.fetch(tmpl)
			tmpl.durableMemfileHeader = tc.deduped
			c.cache.Set(key, tmpl, ttlcache.DefaultTTL)
			if tc.pinned || tc.retired {
				pinForTest(t, c, tmpl)
			}
			if tc.retired {
				c.Invalidate(key)
			}

			// Two bystanders that read other builds, one pinned and one
			// retired: the build is read when any one pin reads it.
			for _, retire := range []bool{false, true} {
				id := uuid.NewString()
				bystander := newUnfetchedTemplate(t, c, id)
				loaded(namesOther, namesOther)(bystander)
				pinForTest(t, c, bystander)
				if retire {
					c.Invalidate(id)
				}
			}

			assert.Equal(t, tc.want, c.ReadsBuild(buildID))
		})
	}

	t.Run("a pinned template of a kind whose headers cannot be asked counts for every build", func(t *testing.T) {
		t.Parallel()

		c, _ := newPinTestCache(time.Hour)
		pinForTest(t, c, newPinTestTemplate(t, other.String()))

		assert.True(t, c.ReadsBuild(buildID))
	})
}

// newDropTestCache is a Cache with the real eviction callback, a folder for
// its templates and a data-file store.
func newDropTestCache(t *testing.T) (*Cache, <-chan string) {
	t.Helper()

	c, evicted := newPinTestCache(time.Hour)
	c.config.BuilderConfig = cfg.BuilderConfig{
		DefaultCacheDir: t.TempDir(),
		StorageConfig:   storage.Config{TemplateCacheDir: t.TempDir()},
	}
	store, err := build.NewDiffStore(c.config, &featureflags.Client{}, c.config.DefaultCacheDir, time.Hour, time.Minute)
	require.NoError(t, err)
	c.buildStore = store

	return c, evicted
}

func addDataFile(t *testing.T, c *Cache, buildID uuid.UUID, diffType build.DiffType) {
	t.Helper()

	file, err := build.NewLocalDiffFile(c.config.DefaultCacheDir, buildID.String(), diffType)
	require.NoError(t, err)
	_, err = file.WriteAt([]byte("saved"), 0)
	require.NoError(t, err)
	diff, err := file.CloseToDiff(header.PageSize)
	require.NoError(t, err)
	c.buildStore.Add(diff)
}

func TestDropBuild(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name                                 string
		pinned, named, fetching, storePinned bool
		// otherSpelling caches the build's entry under another spelling of
		// its ID, as a pause does with the text its caller gave.
		otherSpelling bool
		dropped       bool
	}{
		{name: "nothing uses it", dropped: true},
		{name: "its entry is cached under another spelling of its ID", otherSpelling: true, dropped: true},
		{name: "the fetch of its entry under another spelling has not ended", otherSpelling: true, fetching: true},
		{name: "a pin holds its entry", pinned: true},
		{name: "a header of a pinned later snapshot names it", named: true},
		{name: "the fetch of its entry has not ended", fetching: true},
		{name: "the store pins one of its data files", storePinned: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				c, _ := newDropTestCache(t)
				buildID, later := uuid.New(), uuid.New()

				names := headerNaming(t, buildID)
				endFetch := func(tmpl *storageTemplate) {
					_ = tmpl.memfile.SetValue(deviceWith(names))
					_ = tmpl.rootfs.SetValue(deviceWith(names))
					_ = tmpl.snapfile.SetValue(pathFile(tmpl.paths.CacheSnapfile()))
					_ = tmpl.metafile.SetValue(pathFile(tmpl.paths.CacheMetadata()))
				}

				// Entries of other builds stand on both sides of the build's,
				// whichever way the cache is walked: this one, and the child
				// that is read again below.
				earlier := newUnfetchedTemplate(t, c, uuid.NewString())
				endFetch(earlier)
				c.cache.Set(earlier.paths.BuildID, earlier, ttlcache.DefaultTTL)

				key := buildID.String()
				if tc.otherSpelling {
					key = strings.ToUpper(key)
				}
				entry := newUnfetchedTemplate(t, c, key)
				if !tc.fetching {
					endFetch(entry)
				}
				c.cache.Set(key, entry, ttlcache.DefaultTTL)
				addDataFile(t, c, buildID, build.Memfile)
				addDataFile(t, c, buildID, build.Rootfs)

				// Cached in every case, its headers naming the build: it reads
				// the build only where a pin holds it.
				child := newUnfetchedTemplate(t, c, later.String())
				endFetch(child)
				c.cache.Set(later.String(), child, ttlcache.DefaultTTL)
				addDataFile(t, c, later, build.Memfile)

				// A pinned bystander that reads another build: only a reader
				// of this build may keep it.
				bystander := newUnfetchedTemplate(t, c, uuid.NewString())
				namesOther := headerNaming(t, uuid.New())
				_ = bystander.memfile.SetValue(deviceWith(namesOther))
				_ = bystander.rootfs.SetValue(deviceWith(namesOther))
				defer pinForTest(t, c, bystander)()

				if tc.pinned {
					defer pinForTest(t, c, entry)()
				}
				if tc.named {
					defer pinForTest(t, c, child)()
				}
				if tc.storePinned {
					c.buildStore.Pin(build.GetDiffStoreKey(buildID.String(), build.Rootfs), nil)
				}

				// On a later clock, a drop that touched the entry would move
				// its expiry.
				expiry := c.cache.Get(key, ttlcacheNoTouch).ExpiresAt()
				c.cache.Get(later.String(), ttlcacheNoTouch)
				time.Sleep(time.Minute)

				assert.Equal(t, tc.dropped, c.DropBuild(buildID))
				synctest.Wait()

				item := c.cache.Get(key, ttlcacheNoTouch)
				require.Equal(t, !tc.dropped, item != nil, "the build's entry is cached")
				if item != nil {
					assert.Equal(t, expiry, item.ExpiresAt(), "a refused drop must not restart the entry's expiry")
				}
				_, err := os.Stat(filepath.Dir(entry.paths.CacheSnapfile()))
				assert.Equal(t, !tc.dropped, err == nil, "the entry's folder is on disk")
				for _, diffType := range []build.DiffType{build.Memfile, build.Rootfs} {
					_, ok := c.LookupDiff(buildID.String(), diffType)
					assert.Equal(t, !tc.dropped, ok, "the build's %s is in the store", diffType)
				}

				_, release, cached := c.LookupPinned(t.Context(), later.String())
				release()
				assert.True(t, cached, "another build's entry must stay cached")
				_, ok := c.LookupDiff(later.String(), build.Memfile)
				assert.True(t, ok, "another build's data file must stay in the store")
			})
		})
	}

	t.Run("neither cache holds it", func(t *testing.T) {
		t.Parallel()

		c, _ := newDropTestCache(t)

		assert.True(t, c.DropBuild(uuid.New()))
	})

	t.Run("only the store holds it", func(t *testing.T) {
		t.Parallel()

		c, _ := newDropTestCache(t)
		buildID := uuid.New()
		addDataFile(t, c, buildID, build.Rootfs)

		assert.True(t, c.DropBuild(buildID))
		_, ok := c.LookupDiff(buildID.String(), build.Rootfs)
		assert.False(t, ok, "the build's data file must leave the store")
	})

	// The entry of an earlier build expires long before the sandboxes on its
	// later snapshots end: they read its data files through their own headers.
	t.Run("only the store holds it, and a header of a pinned later snapshot names it", func(t *testing.T) {
		t.Parallel()

		c, _ := newDropTestCache(t)
		buildID := uuid.New()
		addDataFile(t, c, buildID, build.Rootfs)
		child := newUnfetchedTemplate(t, c, uuid.NewString())
		_ = child.memfile.SetValue(deviceWith(headerNaming(t, buildID)))
		_ = child.rootfs.SetValue(deviceWith(headerNaming(t, buildID)))
		defer pinForTest(t, c, child)()

		assert.False(t, c.DropBuild(buildID))
		_, ok := c.LookupDiff(buildID.String(), build.Rootfs)
		assert.True(t, ok, "the data file a pinned snapshot reads must stay in the store")
	})

	t.Run("its entry is of a kind that cannot say whether its fetch has ended", func(t *testing.T) {
		t.Parallel()

		c, _ := newDropTestCache(t)
		buildID := uuid.New()
		c.cache.Set(buildID.String(), newPinTestTemplate(t, buildID.String()), ttlcache.DefaultTTL)

		assert.False(t, c.DropBuild(buildID))
		assert.NotNil(t, c.cache.Get(buildID.String(), ttlcacheNoTouch), "the entry must stay cached")
	})

	t.Run("an entry of it leaves the cache while the drop looks", func(t *testing.T) {
		t.Parallel()

		c, _ := newDropTestCache(t)
		buildID := uuid.New()
		other := newLayerTestTemplate(strings.ToUpper(buildID.String()), layerKindFetched)
		other.resolve()
		c.cache.Set(other.key, other, ttlcache.DefaultTTL)
		// Set last: a walk from the most recent entry reaches it first.
		leaving := &leavingTemplate{newLayerTestTemplate(buildID.String(), layerKindFetched), c.cache}
		leaving.resolve()
		c.cache.Set(leaving.key, leaving, ttlcache.DefaultTTL)

		assert.True(t, c.DropBuild(buildID))
		assert.Nil(t, c.cache.Get(other.key, ttlcacheNoTouch), "the build's other entry must leave the cache too")
	})
}

// leavingTemplate leaves the cache when the drop asks whether its fetch has
// ended, as an entry does whose time runs out during the drop's look: the
// sweep that removes it takes no lock of the drop's.
type leavingTemplate struct {
	*layerTestTemplate

	cache *ttlcache.Cache[string, Template]
}

func (l *leavingTemplate) devicesResolved() bool {
	l.cache.Delete(l.key)

	return l.layerTestTemplate.devicesResolved()
}

// yieldingTemplate yields the processor where the other side of the race gets
// in if nothing holds it back, also on a single processor: when the drop asks
// whether its fetch has ended, after its look and before its forget, and when
// a start asks its key, with the entry in hand and before its pin.
type yieldingTemplate struct {
	*layerTestTemplate
}

func (y *yieldingTemplate) devicesResolved() bool {
	runtime.Gosched()

	return y.layerTestTemplate.devicesResolved()
}

func (y *yieldingTemplate) Files() storage.CachePaths {
	runtime.Gosched()

	return y.layerTestTemplate.Files()
}

// A start that races the drop pins the entry first, and the drop then forgets
// nothing, or it finds no entry and admits its own. It never holds a pin on
// an entry whose build the drop forgot.
func TestDropBuild_RacesAStart(t *testing.T) {
	t.Parallel()

	c, evicted := newDropTestCache(t)

	for i := range 300 {
		buildID := uuid.New()
		old := &yieldingTemplate{newLayerTestTemplate(buildID.String(), layerKindFetched)}
		old.resolve()
		c.cache.Set(old.key, old, ttlcache.DefaultTTL)
		fresh := newLayerTestTemplate(old.key, layerKindFetched)

		var (
			wg      sync.WaitGroup
			got     Template
			release func()
			dropped bool
		)
		start := make(chan struct{})
		wg.Go(func() {
			<-start
			got, _, release = c.lookupOrAdmit(t.Context(), old.key, fresh, time.Hour, true)
		})
		wg.Go(func() {
			<-start
			dropped = c.DropBuild(buildID)
		})
		close(start)
		wg.Wait()

		if dropped {
			require.Same(t, Template(fresh), got, "iteration %d: the start pinned the entry of a build the drop forgot", i)
			waitEvicted(t, evicted, old.key)
		} else {
			require.Same(t, Template(old), got, "iteration %d: the drop forgot nothing, so the entry was there to pin", i)
		}
		release()
	}
}
