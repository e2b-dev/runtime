//go:build linux

package server

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// The names are made by the code that makes them on a node, a bitmap's from
// its file's name and the suffix, so a shape that changes there fails here.
// Each is its build's under every spelling of the ID that a taker can give,
// and a name that only resembles one is nobody's.
func TestBuildNames(t *testing.T) {
	t.Parallel()

	const (
		id    = "550e8400-e29b-41d4-a716-446655440000"
		other = "550e8400-e29b-41d4-a716-446655440001"
	)
	folder := func(spelling string) string {
		paths, err := storage.Paths{BuildID: spelling}.Cache(storage.Config{TemplateCacheDir: t.TempDir()})
		require.NoError(t, err)

		return filepath.Base(filepath.Dir(paths.CacheSnapfile()))
	}
	dataFile := func(spelling string, kind build.DiffType) string {
		return filepath.Base(build.GenerateDiffCachePath("", spelling, kind))
	}

	for name, want := range map[string]string{
		folder(id):                                            id,
		folder(strings.ToUpper(id)):                           id,
		folder(strings.ReplaceAll(id, "-", "")):               id,
		folder("{" + id + "}"):                                id,
		folder("urn:uuid:" + id):                              id,
		dataFile(id, build.Memfile):                           id,
		dataFile(strings.ToUpper(id), build.Rootfs):           id,
		dataFile(id, build.Rootfs) + block.PresenceFileSuffix: id,
		dataFile(id, build.Memfile) + ".dedup":                id,
		id + "-a-kind-added-later":                            id,
		folder(other):                                         other,
		dataFile(other, build.Memfile):                        other,
	} {
		got, ok := buildOfCacheName(name)
		assert.True(t, ok, name)
		assert.Equal(t, uuid.MustParse(want), got, name)
	}

	for name, why := range map[string]string{
		id:                                    "the ID alone is the build's folder in the shared cache",
		id + "0-memfile-0a1b2c3d4e5f6g7h8i9j": "an ID that goes on is not this ID",
		id[:35] + "g-memfile-0a1b2c3d4e5f6g7": "36 characters that are no ID",
		id[:8] + id[9:] + "-memfile-0a1b2c3d": "35 characters are no spelling of an ID",
		"resize-disk-" + id + "-grow.cache":   "a template build's scratch file carries the ID further in",
	} {
		_, ok := buildOfCacheName(name)
		assert.False(t, ok, "%s: %s", name, why)
	}
}

// The names are made by the code that makes them on a node, a bitmap's from
// its overlay's name and the suffix, so a shape that changes there fails
// here. Each is the sandbox's, those of its prefetch harvest too, which are
// never those of a sandbox whose ID is the first word of the harvest's. A
// name that only resembles one is another sandbox's or nobody's.
func TestRunFileNames(t *testing.T) {
	t.Parallel()

	const (
		// As long as the IDs the API makes.
		sandboxID = "i7m2q9x4c1b8d5f0g3h6k"
		random    = "0a1b2c3d4e5f6g7h8i9j"
	)
	cfg := storage.Config{SandboxCacheDir: t.TempDir()}
	var names []string
	for _, id := range []string{sandboxID, harvestSandboxIDPrefix + sandboxID} {
		files := (storage.CachePaths{}).NewSandboxFiles(id)
		names = append(names,
			filepath.Base(files.SandboxCacheRootfsLinkPath(cfg)),
			filepath.Base(files.SandboxFirecrackerSocketPath()),
			filepath.Base(files.SandboxUffdSocketPath()),
			filepath.Base(files.SandboxMetricsFifoPath()),
		)

		base, err := block.NewEmpty(header.PageSize, header.PageSize, uuid.New())
		require.NoError(t, err)
		disk, err := rootfs.NewOverlayDisk(t.Context(), base, files.SandboxCacheRootfsPath(cfg))
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, disk.Close()) })
		_, err = disk.SwapForBackgroundSeal(t.Context())
		require.NoError(t, err)
	}
	overlays, err := filepath.Glob(filepath.Join(cfg.SandboxCacheDir, "*.cow"))
	require.NoError(t, err)
	require.Len(t, overlays, 4)
	for _, overlay := range overlays {
		names = append(names, filepath.Base(overlay), filepath.Base(overlay)+block.PresenceFileSuffix)
	}
	for _, name := range names {
		got, ok := sandboxOfRunFile(name)
		assert.True(t, ok, name)
		assert.Equal(t, sandboxID, got, name)
	}
	// Every kind of file that startup reclaim removes is among the names above.
	for _, glob := range storage.SandboxFileGlobs("", cfg.SandboxCacheDir) {
		assert.True(t, slices.ContainsFunc(names, func(name string) bool {
			matches, _ := filepath.Match(filepath.Base(glob), name)

			return matches
		}), glob)
	}

	// An ID one character apart, an ID that begins with this one, and a seal
	// past the ninth.
	for name, want := range map[string]string{
		"rootfs-" + sandboxID[:20] + "x-" + random + ".cow":  sandboxID[:20] + "x",
		"fc-" + sandboxID + "0-" + random + ".sock":          sandboxID + "0",
		"rootfs-" + sandboxID + "-" + random + "-seal12.cow": sandboxID,
	} {
		got, ok := sandboxOfRunFile(name)
		assert.True(t, ok, name)
		assert.Equal(t, want, got, name)
	}

	for name, why := range map[string]string{
		(storage.CachePaths{}).NewSandboxFiles(sandboxID).SandboxCgroupName():                           "a cgroup is not a file",
		"resize-disk-550e8400-e29b-41d4-a716-446655440000-grow.cache":                                   "a template build's scratch file",
		"rootfs-" + sandboxID + "-" + random + ".cow.bak":                                               "more follows the name",
		"old-rootfs-" + sandboxID + "-" + random + ".cow":                                               "more precedes the name",
		"fc-" + sandboxID + "-" + random + ".cow":                                                       "no file has this kind with this extension",
		"rootfs-" + sandboxID + "-" + random[1:] + ".cow":                                               "the random part is too short",
		"rootfs-" + sandboxID + "-" + random + "0.cow":                                                  "the random part is too long",
		"rootfs-" + sandboxID + "-" + strings.ToUpper(random) + ".cow":                                  "the random part has no capitals",
		"rootfs-prefetch-" + sandboxID + "-" + random + ".cow":                                          "a sandbox ID has no hyphen",
		"rootfs-" + strings.ToUpper(sandboxID) + "-" + random + ".cow":                                  "a sandbox ID has no capitals",
		"rootfs-" + harvestSandboxIDPrefix + harvestSandboxIDPrefix + sandboxID + "-" + random + ".cow": "a harvest's prefix comes once",
		"rootfs-other-harvest-" + sandboxID + "-" + random + ".cow":                                     "only its own prefix names a harvest",
	} {
		_, ok := sandboxOfRunFile(name)
		assert.False(t, ok, "%s: %s", name, why)
	}
}
