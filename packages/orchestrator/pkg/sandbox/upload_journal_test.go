//go:build linux

package sandbox

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/peerclient"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	headers "github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

const journalTestBoot = "boot-1"

func testJournal(t *testing.T) *UploadJournal {
	t.Helper()

	return &UploadJournal{dir: t.TempDir(), bootID: journalTestBoot}
}

// journalEntries are the names in the journal's directory.
func journalEntries(t *testing.T, j *UploadJournal) []string {
	t.Helper()

	dirs, err := os.ReadDir(j.dir)
	require.NoError(t, err)

	names := make([]string, 0, len(dirs))
	for _, d := range dirs {
		names = append(names, d.Name())
	}

	return names
}

// localDiff is a diff file in the node's cache, as a pause leaves it.
func localDiff(t *testing.T, dir string, buildID uuid.UUID, diffType build.DiffType, fill byte) build.Diff {
	t.Helper()

	f, err := build.NewLocalDiffFile(dir, buildID.String(), diffType)
	require.NoError(t, err)

	data := make([]byte, 2*testBlockSize)
	for i := range data {
		data[i] = fill + byte(i%7)
	}
	_, err = f.Write(data)
	require.NoError(t, err)

	diff, err := f.CloseToDiff(testBlockSize)
	require.NoError(t, err)
	t.Cleanup(func() { _ = diff.Close() })

	return diff
}

// selfHeader is the header of a layer that maps every block to its own build,
// as it is in memory before its upload.
func selfHeader(t *testing.T, buildID uuid.UUID, version uint64) *headers.Header {
	t.Helper()

	h, err := headers.NewHeader(&headers.Metadata{
		Version: version, BlockSize: testBlockSize, Size: 2 * testBlockSize, Generation: 1,
		BuildId: buildID, BaseBuildId: buildID,
	}, []headers.BuildMap{{Offset: 0, Length: 2 * testBlockSize, BuildId: buildID}})
	require.NoError(t, err)
	h.IncompletePendingUpload = true

	return h
}

// pausedSnapshot is a snapshot with its files in dir, as a pause leaves it.
func pausedSnapshot(t *testing.T, dir string, buildID uuid.UUID, filesystemOnly bool) *Snapshot {
	t.Helper()

	snapfile := filepath.Join(dir, "snapfile")
	require.NoError(t, os.WriteFile(snapfile, []byte("vm state"), 0o600))
	metafile := filepath.Join(dir, "metadata.json")
	require.NoError(t, os.WriteFile(metafile, []byte(`{"version":2}`), 0o600))

	snap := &Snapshot{
		BuildID: buildID,
		MemorySnapshot: MemorySnapshot{
			Diff:       localDiff(t, dir, buildID, build.Memfile, 'm'),
			DiffHeader: NewResolvedDiffHeader(selfHeader(t, buildID, headers.MetadataVersionV4)),
			BlockSize:  testBlockSize,
		},
		RootfsDiff:       localDiff(t, dir, buildID, build.Rootfs, 'r'),
		RootfsDiffHeader: NewResolvedDiffHeader(selfHeader(t, buildID, headers.MetadataVersionV4)),
		RootfsBlockSize:  testBlockSize,
		Snapfile:         template.NewLocalFileLink(snapfile),
		Metafile:         template.NewLocalFileLink(metafile),
	}
	if filesystemOnly {
		snap.FilesystemSnapshot = true
		snap.MemorySnapshot = MemorySnapshot{Diff: &build.NoDiff{}, DiffHeader: NewResolvedDiffHeader(nil)}
	}

	return snap
}

func pauseUpload(t *testing.T, snap *Snapshot, store storage.StorageProvider, ff *featureflags.Client) *Upload {
	t.Helper()

	return pauseUploadWith(t, snap, store, ff, storage.CompressConfig{})
}

func pauseUploadWith(t *testing.T, snap *Snapshot, store storage.StorageProvider, ff *featureflags.Client, compress storage.CompressConfig) *Upload {
	t.Helper()

	u, err := NewUpload(t.Context(), nil, snap, store, compress, ff, storage.UseCasePause,
		storage.ObjectMetadata{storage.ObjectMetadataTeamID: "team-1"}, nil)
	require.NoError(t, err)

	return u
}

func folderStore(t *testing.T) (storage.StorageProvider, string) {
	t.Helper()

	dir := t.TempDir()
	store, err := storage.NewProvider(t.Context(), storage.Spec{Provider: storage.LocalStorageProvider, BasePath: dir})
	require.NoError(t, err)

	return store, dir
}

// storedObjects are the files under dir, by their path in it.
func storedObjects(t *testing.T, dir string) map[string]string {
	t.Helper()

	objects := map[string]string{}
	require.NoError(t, filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		objects[rel] = string(data)

		return err
	}))

	return objects
}

func inAnHour() time.Time {
	return time.Now().Add(time.Hour)
}

// A resumed upload is one more attempt of the upload: it leaves in storage
// what the process that took the snapshot would have left, from the journal
// alone, after the node's cache directories are gone.
func TestUploadJournal_ResumedUploadWritesWhatTheUploadWrites(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name           string
		v4             bool
		compress       storage.CompressConfig
		filesystemOnly bool
	}{
		{name: "v3 layout"},
		{name: "v4 layout", v4: true},
		{name: "compressed", compress: storage.CompressConfig{Enabled: true, Type: "zstd", Level: 2, FrameSizeKB: 256}},
		{name: "filesystem-only snapshot", filesystemOnly: true},
		{name: "filesystem-only snapshot, v4 layout", v4: true, filesystemOnly: true},
		{name: "filesystem-only snapshot, compressed", compress: storage.CompressConfig{Enabled: true, Type: "zstd", Level: 2, FrameSizeKB: 256}, filesystemOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var ff *featureflags.Client
			if tc.v4 {
				ff = newV4HeaderFF(t, true)
			}

			cache := t.TempDir()
			buildID := uuid.New()
			store, storeDir := folderStore(t)
			u := pauseUploadWith(t, pausedSnapshot(t, cache, buildID, tc.filesystemOnly), store, ff, tc.compress)
			require.NoError(t, u.Run(t.Context()))
			want := storedObjects(t, storeDir)
			require.NotEmpty(t, want)

			j := testJournal(t)
			deadline := inAnHour()
			require.NoError(t, j.Record(t.Context(), u, deadline))

			// A new process empties the cache directories before it reads the journal.
			require.NoError(t, os.RemoveAll(cache))

			pending, dropped := j.Pending(t.Context())
			require.Len(t, pending, 1)
			assert.Zero(t, dropped)
			assert.Equal(t, buildID, pending[0].BuildID)
			assert.True(t, deadline.Equal(pending[0].Deadline))
			assert.Equal(t, "team-1", pending[0].TeamID)
			assert.Equal(t, tc.filesystemOnly, pending[0].FilesystemSnapshot)
			// The entry links what the upload reads, and nothing else.
			if tc.filesystemOnly {
				assert.ElementsMatch(t, []string{storage.RootfsName, storage.MetadataName}, slices.Collect(maps.Keys(pending[0].entry.Files)))
			} else {
				assert.ElementsMatch(t, []string{storage.MemfileName, storage.RootfsName, storage.SnapfileName, storage.MetadataName}, slices.Collect(maps.Keys(pending[0].entry.Files)))
			}

			resumedStore, resumedDir := folderStore(t)
			resumed, err := pending[0].Upload(nil, resumedStore)
			require.NoError(t, err)
			require.NoError(t, resumed.Run(t.Context()))

			assert.Equal(t, want, storedObjects(t, resumedDir))
		})
	}
}

// The header an upload starts from decides what it writes, so the journal
// gives it back as it was in memory, whatever its version.
func TestUploadJournal_KeepsHeadersAsTheyAreInMemory(t *testing.T) {
	t.Parallel()

	for _, version := range []uint64{3, headers.MetadataVersionV4, headers.MetadataVersionV5} {
		for _, incomplete := range []bool{true, false} {
			t.Run(fmt.Sprintf("version %d, incomplete %t", version, incomplete), func(t *testing.T) {
				t.Parallel()

				buildID, parentID := uuid.New(), uuid.New()
				h, err := headers.NewHeader(&headers.Metadata{
					Version: version, BlockSize: testBlockSize, Size: 2 * testBlockSize, Generation: 7,
					BuildId: buildID, BaseBuildId: parentID,
				}, []headers.BuildMap{
					{Offset: 0, Length: testBlockSize, BuildId: parentID, BuildStorageOffset: testBlockSize},
					{Offset: testBlockSize, Length: testBlockSize, BuildId: buildID},
				})
				require.NoError(t, err)
				h.Builds = map[uuid.UUID]headers.BuildData{parentID: {Size: 3 * testBlockSize, Checksum: [32]byte{1, 2, 3}}}
				h.IncompletePendingUpload = incomplete

				snap := pausedSnapshot(t, t.TempDir(), buildID, false)
				snap.MemorySnapshot.DiffHeader = NewResolvedDiffHeader(h)
				store, _ := folderStore(t)
				j := testJournal(t)
				require.NoError(t, j.Record(t.Context(), pauseUpload(t, snap, store, nil), inAnHour()))

				pending, _ := j.Pending(t.Context())
				require.Len(t, pending, 1)
				got := pending[0].headers[storage.MemfileName]
				require.NotNil(t, got)

				assert.Equal(t, h.Metadata, got.Metadata)
				assert.Equal(t, h.Builds, got.Builds)
				assert.Equal(t, incomplete, got.IncompletePendingUpload)

				wantWire, err := serializeJournalHeader(h)
				require.NoError(t, err)
				gotWire, err := serializeJournalHeader(got)
				require.NoError(t, err)
				assert.Equal(t, wantWire, gotWire, "the mapping and the build entries survive the journal")
			})
		}
	}
}

// The entry is written from the point the upload itself may read the files. A
// snapshot whose files never complete has none.
func TestUploadJournal_NoEntryUntilTheLocalFilesAreComplete(t *testing.T) {
	t.Parallel()

	t.Run("the rootfs seal fails", func(t *testing.T) {
		t.Parallel()

		seal := utils.NewSetOnce[build.Diff]()
		require.NoError(t, seal.SetError(build.ErrDeferredSealFailed))
		snap := pausedSnapshot(t, t.TempDir(), uuid.New(), false)
		snap.RootfsDiff = build.NewDeferredDiff("rootfs", testBlockSize, seal)
		store, _ := folderStore(t)

		j := testJournal(t)
		err := j.Record(t.Context(), pauseUpload(t, snap, store, nil), inAnHour())
		require.ErrorIs(t, err, build.ErrDeferredSealFailed)
		assert.Empty(t, journalEntries(t, j))
	})

	t.Run("the upload ends while the seal is pending", func(t *testing.T) {
		t.Parallel()

		seal := utils.NewSetOnce[build.Diff]()
		snap := pausedSnapshot(t, t.TempDir(), uuid.New(), false)
		snap.RootfsDiff = build.NewDeferredDiff("rootfs", testBlockSize, seal)
		store, _ := folderStore(t)

		ctx, cancel := context.WithCancel(t.Context())
		j := testJournal(t)
		done := make(chan error, 1)
		u := pauseUpload(t, snap, store, nil)
		go func() { done <- j.Record(ctx, u, inAnHour()) }()

		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		assert.Empty(t, journalEntries(t, j))
	})

	t.Run("the upload ended before the entry was whole", func(t *testing.T) {
		t.Parallel()

		store, _ := folderStore(t)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		j := testJournal(t)
		err := j.Record(ctx, pauseUpload(t, pausedSnapshot(t, t.TempDir(), uuid.New(), false), store, nil), inAnHour())
		require.ErrorIs(t, err, context.Canceled)
		assert.Empty(t, journalEntries(t, j))
	})
}

// An entry that cannot run is removed and never uploaded: the journal's files
// are not synced, the write window is a contract with callers, and a file
// that is not what the entry recorded is not the snapshot.
func TestUploadJournal_DropsEntriesThatCannotRun(t *testing.T) {
	t.Parallel()

	rewriteEntry := func(t *testing.T, dir string, change func(*journalEntry)) {
		t.Helper()

		path := filepath.Join(dir, journalEntryFile)
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		var entry journalEntry
		require.NoError(t, json.Unmarshal(data, &entry))
		change(&entry)
		data, err = json.Marshal(entry)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path, data, 0o600))
	}

	for _, tc := range []struct {
		name string
		// spoil changes the journal j, whose one entry is in dir.
		spoil func(t *testing.T, j *UploadJournal, dir string)
	}{
		{name: "written under another boot", spoil: func(_ *testing.T, j *UploadJournal, _ string) {
			j.bootID = "boot-2"
		}},
		{name: "past the snapshot's write window", spoil: func(t *testing.T, _ *UploadJournal, dir string) {
			t.Helper()
			rewriteEntry(t, dir, func(e *journalEntry) { e.Deadline = time.Now().Add(-time.Second) })
		}},
		{name: "another layout", spoil: func(t *testing.T, _ *UploadJournal, dir string) {
			t.Helper()
			rewriteEntry(t, dir, func(e *journalEntry) { e.Version = journalEntryVersion + 1 })
		}},
		{name: "never finished", spoil: func(t *testing.T, _ *UploadJournal, dir string) {
			t.Helper()
			require.NoError(t, os.Rename(dir, dir+journalTmpSuffix))
		}},
		{name: "under another build's name", spoil: func(t *testing.T, _ *UploadJournal, dir string) {
			t.Helper()
			require.NoError(t, os.Rename(dir, filepath.Join(filepath.Dir(dir), uuid.NewString())))
		}},
		{name: "no entry file", spoil: func(t *testing.T, _ *UploadJournal, dir string) {
			t.Helper()
			require.NoError(t, os.Remove(filepath.Join(dir, journalEntryFile)))
		}},
		{name: "an entry file that does not parse", spoil: func(t *testing.T, _ *UploadJournal, dir string) {
			t.Helper()
			require.NoError(t, os.WriteFile(filepath.Join(dir, journalEntryFile), []byte("{"), 0o600))
		}},
		{name: "a file is shorter than recorded", spoil: func(t *testing.T, _ *UploadJournal, dir string) {
			t.Helper()
			require.NoError(t, os.Truncate(filepath.Join(dir, storage.MemfileName), testBlockSize))
		}},
		{name: "a file is gone", spoil: func(t *testing.T, _ *UploadJournal, dir string) {
			t.Helper()
			require.NoError(t, os.Remove(filepath.Join(dir, storage.RootfsName)))
		}},
		{name: "a header is gone", spoil: func(t *testing.T, _ *UploadJournal, dir string) {
			t.Helper()
			require.NoError(t, os.Remove(filepath.Join(dir, storage.RootfsName+storage.HeaderSuffix)))
		}},
		{name: "a header does not parse", spoil: func(t *testing.T, _ *UploadJournal, dir string) {
			t.Helper()
			require.NoError(t, os.WriteFile(filepath.Join(dir, storage.MemfileName+storage.HeaderSuffix), []byte("not a header"), 0o600))
		}},
		{name: "run again by as many processes as may", spoil: func(t *testing.T, _ *UploadJournal, dir string) {
			t.Helper()
			require.NoError(t, os.WriteFile(filepath.Join(dir, journalResumesFile), make([]byte, maxResumes), 0o600))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			buildID := uuid.New()
			store, _ := folderStore(t)
			j := testJournal(t)
			require.NoError(t, j.Record(t.Context(), pauseUpload(t, pausedSnapshot(t, t.TempDir(), buildID, false), store, nil), inAnHour()))
			require.Equal(t, []string{buildID.String()}, journalEntries(t, j))

			tc.spoil(t, j, j.entryDir(buildID))

			pending, dropped := j.Pending(t.Context())
			assert.Empty(t, pending)
			assert.Equal(t, 1, dropped)
			assert.Empty(t, journalEntries(t, j), "an entry that cannot run is removed")
		})
	}
}

// An upload that brings the process down would do so at every start. The
// journal hands it to maxResumes processes, then drops it.
func TestUploadJournal_HandsAnUploadToAFewProcessesOnly(t *testing.T) {
	t.Parallel()

	buildID := uuid.New()
	store, _ := folderStore(t)
	j := testJournal(t)
	require.NoError(t, j.Record(t.Context(), pauseUpload(t, pausedSnapshot(t, t.TempDir(), buildID, false), store, nil), inAnHour()))

	for process := 1; process <= maxResumes; process++ {
		pending, dropped := j.Pending(t.Context())
		require.Len(t, pending, 1, "process %d", process)
		require.Equal(t, buildID, pending[0].BuildID)
		require.Zero(t, dropped)
	}

	pending, dropped := j.Pending(t.Context())
	require.Empty(t, pending)
	require.Equal(t, 1, dropped)
	require.Empty(t, journalEntries(t, j))
}

func TestUploadJournal_Remove(t *testing.T) {
	t.Parallel()

	buildID := uuid.New()
	store, _ := folderStore(t)
	j := testJournal(t)
	require.NoError(t, j.Remove(buildID), "a build without an entry")

	require.NoError(t, j.Record(t.Context(), pauseUpload(t, pausedSnapshot(t, t.TempDir(), buildID, false), store, nil), inAnHour()))
	require.NoError(t, j.Remove(buildID))

	assert.Empty(t, journalEntries(t, j))
	pending, dropped := j.Pending(t.Context())
	assert.Empty(t, pending)
	assert.Zero(t, dropped)
}

// A snapshot taken on top of one whose upload has not ended waits for that
// upload. Both can be in the journal, and the wait has to hold there too.
func TestUploadJournal_ResumedUploadWaitsForTheOneItBuildsOn(t *testing.T) {
	t.Parallel()

	ff := newV4HeaderFF(t, true)
	parentCache, childCache := t.TempDir(), t.TempDir()
	store, _ := folderStore(t)
	j := testJournal(t)

	parentID, childID := uuid.New(), uuid.New()
	parent := pausedSnapshot(t, parentCache, parentID, false)
	require.NoError(t, j.Record(t.Context(), pauseUpload(t, parent, store, ff), inAnHour()))

	// The child's memory maps one block to the parent's build and one to its own.
	child := pausedSnapshot(t, childCache, childID, false)
	childHeader, err := headers.NewHeader(&headers.Metadata{
		Version: headers.MetadataVersionV4, BlockSize: testBlockSize, Size: 2 * testBlockSize, Generation: 2,
		BuildId: childID, BaseBuildId: parentID,
	}, []headers.BuildMap{
		{Offset: 0, Length: testBlockSize, BuildId: parentID},
		{Offset: testBlockSize, Length: testBlockSize, BuildId: childID},
	})
	require.NoError(t, err)
	childHeader.IncompletePendingUpload = true
	child.MemorySnapshot.DiffHeader = NewResolvedDiffHeader(childHeader)
	require.NoError(t, j.Record(t.Context(), pauseUpload(t, child, store, ff), time.Now().Add(2*time.Hour)))

	require.NoError(t, os.RemoveAll(parentCache))
	require.NoError(t, os.RemoveAll(childCache))

	uploads, _ := newUploads(t)
	uploads.p2p = peerclient.NopResolver()

	pending, _ := j.Pending(t.Context())
	require.Len(t, pending, 2)
	require.Equal(t, parentID, pending[0].BuildID, "the earlier deadline first")
	resumedParent, err := pending[0].Upload(uploads, store)
	require.NoError(t, err)
	resumedChild, err := pending[1].Upload(uploads, store)
	require.NoError(t, err)

	// The child's upload walks to its parent, and the counter of those walks
	// is one for the package: the test holds it while the walk runs, as every
	// test that walks ancestors does.
	walks := watchAncestorResolutions(t)

	childDone := make(chan error, 1)
	go func() { childDone <- resumedChild.Run(t.Context()) }()

	select {
	case err := <-childDone:
		require.Failf(t, "the child's upload ended before its parent's", "%v", err)
	case <-time.After(200 * time.Millisecond):
	}

	require.NoError(t, resumedParent.Run(t.Context()))
	resumedParent.Finish(t.Context(), nil)
	require.NoError(t, <-childDone)
	require.Equal(t, map[string]int64{"future_no_entry/storage_heal": 1}, walks())

	parentStored, _, err := headers.LoadStoredHeader(t.Context(), store, storage.Paths{BuildID: parentID.String()}.HeaderFile(storage.MemfileName))
	require.NoError(t, err)
	childStored, _, err := headers.LoadStoredHeader(t.Context(), store, storage.Paths{BuildID: childID.String()}.HeaderFile(storage.MemfileName))
	require.NoError(t, err)
	require.Contains(t, parentStored.Builds, parentID)
	assert.Equal(t, parentStored.Builds[parentID], childStored.Builds[parentID], "the child's header carries the parent's entry as the parent's upload published it")
}
