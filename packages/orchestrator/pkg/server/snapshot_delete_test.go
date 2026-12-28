//go:build linux

package server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	storagepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/sandbox/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
)

// The outcomes as the contract's stubs name them, so that a test does not take
// its expected value from the code it tests.
const (
	outcomeGone          = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_GONE
	outcomeNotAttempted  = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_NOT_ATTEMPTED
	outcomeStillWritten  = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_STILL_WRITTEN
	outcomeInUse         = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_IN_USE
	outcomeLabelMismatch = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_LABEL_MISMATCH
	outcomeKeptCopies    = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_KEPT_COPIES
	outcomeFilesRemain   = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_FILES_REMAIN
	outcomeStorageError  = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_STORAGE_ERROR
)

const (
	pause         = string(storage.ObjectOriginPause)
	ownTemplate   = "template-of-sandbox-a"
	otherTemplate = "template-of-sandbox-b"
)

var (
	ownTeam   = uuid.MustParse("a1b2c3d4-1111-4111-8111-11111111beef")
	otherTeam = uuid.MustParse("e5f6a7b8-2222-4222-8222-22222222cafe")
	snapshotA = uuid.MustParse("0b9f1c7e-3d2a-4c55-9a1e-5f6d7c8b9a01")
	snapshotB = uuid.MustParse("0b9f1c7e-3d2a-4c55-9a1e-5f6d7c8b9a02")
	snapshotC = uuid.MustParse("0b9f1c7e-3d2a-4c55-9a1e-5f6d7c8b9a03")

	errRefused    = errors.New("storage refused the request")
	errRefusedToo = errors.New("storage refused another request")
	errNoAnswer   = fmt.Errorf("storage did not answer: %w", context.DeadlineExceeded)
	errCut        = fmt.Errorf("the call ended during the request: %w", context.Canceled)
)

type (
	outcomes = []storagepb.SnapshotFilesOutcome
	folders  = map[uuid.UUID][]storage.BuildObject
)

// deadlineContext is a call whose deadline has passed once passed is set,
// while its context does not say so yet.
type deadlineContext struct {
	context.Context //nolint:containedctx // the call under test

	passed *bool
}

func (c deadlineContext) Deadline() (time.Time, bool) {
	if *c.passed {
		return time.Now().Add(-time.Nanosecond), true
	}

	return c.Context.Deadline()
}

// brieflyEnded is a call that says it has ended at one of the checks made of
// it and not at the checks after that, as a limit does when it is read from a
// clock that is then set back.
type brieflyEnded struct {
	context.Context //nolint:containedctx // the call under test

	checks, endedAt int
}

func (c *brieflyEnded) Err() error {
	if c.checks++; c.checks == c.endedAt {
		return context.Canceled
	}

	return nil
}

func labels(team, origin, template string) storage.ObjectMetadata {
	return storage.ObjectMetadata{
		storage.ObjectMetadataTeamID:      team,
		storage.ObjectMetadataBuildOrigin: origin,
		storage.ObjectMetadataTemplateID:  template,
	}
}

func object(id uuid.UUID, name string, metadata storage.ObjectMetadata) storage.BuildObject {
	return storage.BuildObject{Name: id.String() + "/" + name, Metadata: metadata}
}

// pauseFiles are files of a snapshot that a pause took for ownTeam under
// ownTemplate.
func pauseFiles(id uuid.UUID, names ...string) []storage.BuildObject {
	files := make([]storage.BuildObject, 0, len(names))
	for _, name := range names {
		files = append(files, object(id, name, labels(ownTeam.String(), pause, ownTemplate)))
	}

	return files
}

func keptCopy(o storage.BuildObject) storage.BuildObject {
	o.Kept = true

	return o
}

// memoryBucket is storage in memory. It never acts on the context, so a test
// sees what the node itself does once a call has ended. A delete that fails
// answers "kept" both ways, false when the object stays and true when it
// went: the capability gives that value no meaning beside an error.
type memoryBucket struct {
	folders folders
	// softDelete answers a delete as not final and keeps the object as a copy.
	softDelete bool
	// versioning answers a delete as final and keeps the object as a copy.
	versioning bool
	// listErr fails a list, by its number from 1.
	listErr map[int]error
	// deleteErr fails the delete of a name and leaves the object.
	deleteErr map[string]error
	// lostAnswer fails the delete of a name after the object went.
	lostAnswer map[string]error
	// afterList and afterDelete run once the list or the delete of that number
	// has been answered.
	afterList, afterDelete map[int]func()

	lists   int
	deletes []string
	// contexts are the contexts the requests came with.
	contexts []context.Context
	events   *[]string
}

func (b *memoryBucket) note(ctx context.Context, event string) {
	b.contexts = append(b.contexts, ctx)
	if b.events != nil {
		*b.events = append(*b.events, event)
	}
}

func (b *memoryBucket) BucketAddress() string { return "https://account.example/container" }

func (b *memoryBucket) ListBuild(ctx context.Context, id uuid.UUID) ([]storage.BuildObject, error) {
	b.lists++
	b.note(ctx, "list")
	if after := b.afterList[b.lists]; after != nil {
		defer after()
	}
	if err := b.listErr[b.lists]; err != nil {
		return nil, err
	}

	return slices.Clone(b.folders[id]), nil
}

func (b *memoryBucket) DeleteBuildObject(ctx context.Context, id uuid.UUID, name string) (bool, error) {
	b.deletes = append(b.deletes, name)
	b.note(ctx, "delete")
	if after := b.afterDelete[len(b.deletes)]; after != nil {
		defer after()
	}
	if err := b.deleteErr[name]; err != nil {
		return false, err
	}

	var left []storage.BuildObject
	for _, o := range b.folders[id] {
		switch {
		case o.Name != name:
			left = append(left, o)
		case b.softDelete || b.versioning:
			left = append(left, keptCopy(o))
		}
	}
	b.folders[id] = left

	if err := b.lostAnswer[name]; err != nil {
		return true, err
	}

	return b.softDelete, nil
}

func TestDeleteStoredFiles(t *testing.T) {
	t.Parallel()

	memfile := snapshotA.String() + "/memfile"
	metadata := snapshotA.String() + "/metadata.json"
	all := []string{"memfile", "metadata.json", "snapfile"}
	threeFiles := func() folders { return folders{snapshotA: pauseFiles(snapshotA, all...)} }

	for name, tc := range map[string]struct {
		bucket *memoryBucket
		// arrange sets what happens during the call, once the bucket exists.
		arrange  func(b *memoryBucket)
		want     storagepb.SnapshotFilesOutcome
		wantStop bool
		// wantDeleted are the names storage is asked to delete, in order.
		wantDeleted []string
		wantLists   int
		wantErr     error
		// wantAlso is a second error the function reports.
		wantAlso error
		// wantNamed is the file the error names, where no request failed.
		wantNamed string
	}{
		"a folder that is empty already is gone, on one list": {
			bucket: &memoryBucket{}, want: outcomeGone, wantLists: 1,
		},
		"a pause's files and an unfinished upload go": {
			bucket: &memoryBucket{folders: folders{snapshotA: append(threeFiles()[snapshotA],
				storage.BuildObject{Name: snapshotA.String() + "/Rootfs.ext4.zstd", Unfinished: true})}},
			want: outcomeGone, wantDeleted: append(slices.Clone(all), "Rootfs.ext4.zstd"), wantLists: 2,
		},
		"a folder that holds only an unfinished upload goes, with no label to read": {
			bucket: &memoryBucket{folders: folders{snapshotA: {{Name: memfile, Unfinished: true}}}},
			want:   outcomeGone, wantDeleted: []string{"memfile"}, wantLists: 2,
		},
		"a team label spelled in upper case is the same team": {
			bucket: &memoryBucket{folders: folders{snapshotA: {
				object(snapshotA, "memfile", labels(strings.ToUpper(ownTeam.String()), pause, ownTemplate)),
			}}},
			want: outcomeGone, wantDeleted: []string{"memfile"}, wantLists: 2,
		},
		"a file and its blob snapshot, listed under one name, take one delete": {
			bucket: &memoryBucket{folders: folders{snapshotA: pauseFiles(snapshotA, "metadata.json", "memfile", "metadata.json")}},
			want:   outcomeGone, wantDeleted: []string{"metadata.json", "memfile"}, wantLists: 2,
		},
		"a copy that storage keeps in the first list: nothing is deleted, and the call goes on": {
			bucket: &memoryBucket{folders: folders{snapshotA: append(
				[]storage.BuildObject{keptCopy(pauseFiles(snapshotA, "metadata.json")[0])}, threeFiles()[snapshotA]...)}},
			want: outcomeKeptCopies, wantLists: 1,
		},
		"a kept copy beside a file of another team is answered as a kept copy": {
			bucket: &memoryBucket{folders: folders{snapshotA: {
				object(snapshotA, "memfile", labels(otherTeam.String(), pause, ownTemplate)),
				{Name: memfile, Kept: true},
			}}},
			want: outcomeKeptCopies, wantLists: 1,
		},
		"a delete that storage does not answer as final ends the call after one file": {
			bucket: &memoryBucket{softDelete: true, folders: threeFiles()},
			want:   outcomeKeptCopies, wantStop: true, wantDeleted: []string{"memfile"}, wantLists: 1,
		},
		"deletes answered as final that leave kept copies end the call at the second list": {
			bucket: &memoryBucket{versioning: true, folders: threeFiles()},
			want:   outcomeKeptCopies, wantStop: true, wantDeleted: all, wantLists: 2,
		},
		"a refused delete and then one not answered as final: a kept copy, and the call ends": {
			bucket: &memoryBucket{softDelete: true, deleteErr: map[string]error{memfile: errRefused}, folders: threeFiles()},
			want:   outcomeKeptCopies, wantStop: true, wantDeleted: []string{"memfile", "metadata.json"}, wantLists: 1, wantErr: errRefused,
		},
		"a refused delete and kept copies in the second list: a kept copy, and the call ends": {
			bucket: &memoryBucket{versioning: true, deleteErr: map[string]error{memfile: errRefused}, folders: threeFiles()},
			want:   outcomeKeptCopies, wantStop: true, wantDeleted: all, wantLists: 2, wantErr: errRefused,
		},
		"a refused last delete and kept copies before it in the second list: a kept copy, and the call ends": {
			bucket: &memoryBucket{versioning: true, deleteErr: map[string]error{snapshotA.String() + "/snapfile": errRefused}, folders: threeFiles()},
			want:   outcomeKeptCopies, wantStop: true, wantDeleted: all, wantLists: 2, wantErr: errRefused,
		},
		"the first list is refused: no list, and the call goes on": {
			bucket: &memoryBucket{listErr: map[int]error{1: errRefused}, folders: threeFiles()},
			want:   outcomeStorageError, wantLists: 1, wantErr: errRefused,
		},
		"the first list is not answered in time: the call ends": {
			bucket: &memoryBucket{listErr: map[int]error{1: errNoAnswer}, folders: threeFiles()},
			want:   outcomeStorageError, wantStop: true, wantLists: 1, wantErr: context.DeadlineExceeded,
		},
		"a list that the call's end cuts short: the call ends": {
			bucket: &memoryBucket{listErr: map[int]error{1: errCut}, folders: threeFiles()},
			want:   outcomeStorageError, wantStop: true, wantLists: 1, wantErr: context.Canceled,
		},
		"a delete that the call's end cuts short: nothing more is sent": {
			bucket: &memoryBucket{deleteErr: map[string]error{metadata: errCut}, folders: threeFiles()},
			want:   outcomeStorageError, wantStop: true, wantDeleted: []string{"memfile", "metadata.json"}, wantLists: 1, wantErr: context.Canceled,
		},
		"a refused delete and then one that is not answered in time: the refusal is still reported": {
			bucket: &memoryBucket{deleteErr: map[string]error{memfile: errRefused, metadata: errNoAnswer}, folders: threeFiles()},
			want:   outcomeStorageError, wantStop: true, wantDeleted: []string{"memfile", "metadata.json"}, wantLists: 1, wantErr: context.DeadlineExceeded, wantAlso: errRefused,
		},
		"a refused delete and then a second list that is not answered in time: the refusal is still reported": {
			bucket: &memoryBucket{deleteErr: map[string]error{memfile: errRefused}, listErr: map[int]error{2: errNoAnswer}, folders: threeFiles()},
			want:   outcomeStorageError, wantStop: true, wantDeleted: all, wantLists: 2, wantErr: context.DeadlineExceeded, wantAlso: errRefused,
		},
		"two refused deletes: both are reported": {
			bucket: &memoryBucket{deleteErr: map[string]error{memfile: errRefused, metadata: errRefusedToo}, folders: threeFiles()},
			want:   outcomeStorageError, wantDeleted: all, wantLists: 2, wantErr: errRefused, wantAlso: errRefusedToo,
		},
		"a refused delete: the other names are still sent, and the list shows what is left": {
			bucket: &memoryBucket{deleteErr: map[string]error{metadata: errRefused}, folders: threeFiles()},
			want:   outcomeStorageError, wantDeleted: all, wantLists: 2, wantErr: errRefused,
		},
		"a delete whose answer is lost after the file went: the list decides": {
			bucket: &memoryBucket{lostAnswer: map[string]error{metadata: errRefused}, folders: threeFiles()},
			want:   outcomeGone, wantDeleted: all, wantLists: 2,
		},
		"a delete that is not answered in time: nothing more is sent, and the call ends": {
			bucket: &memoryBucket{deleteErr: map[string]error{metadata: errNoAnswer}, folders: threeFiles()},
			want:   outcomeStorageError, wantStop: true, wantDeleted: []string{"memfile", "metadata.json"}, wantLists: 1, wantErr: context.DeadlineExceeded,
		},
		"the second list is refused: never gone, and the call goes on": {
			bucket: &memoryBucket{listErr: map[int]error{2: errRefused}, folders: threeFiles()},
			want:   outcomeStorageError, wantDeleted: all, wantLists: 2, wantErr: errRefused,
		},
		"the second list is not answered in time: the call ends": {
			bucket: &memoryBucket{listErr: map[int]error{2: errNoAnswer}, folders: threeFiles()},
			want:   outcomeStorageError, wantStop: true, wantDeleted: all, wantLists: 2, wantErr: context.DeadlineExceeded,
		},
		"a second list that the call's end cuts short: the call ends": {
			bucket: &memoryBucket{listErr: map[int]error{2: errCut}, folders: threeFiles()},
			want:   outcomeStorageError, wantStop: true, wantDeleted: all, wantLists: 2, wantErr: context.Canceled,
		},
		"a file written under a new name after the first list is seen by the second": {
			bucket: &memoryBucket{folders: threeFiles()},
			arrange: func(b *memoryBucket) {
				b.afterDelete = map[int]func(){3: func() { b.folders[snapshotA] = pauseFiles(snapshotA, "rootfs.ext4") }}
			},
			want: outcomeFilesRemain, wantDeleted: all, wantLists: 2, wantNamed: "rootfs.ext4",
		},
		"an unfinished upload that the second list shows is not gone": {
			bucket: &memoryBucket{folders: threeFiles()},
			arrange: func(b *memoryBucket) {
				b.afterDelete = map[int]func(){3: func() {
					b.folders[snapshotA] = []storage.BuildObject{{Name: snapshotA.String() + "/rootfs.ext4.zstd", Unfinished: true}}
				}}
			},
			want: outcomeFilesRemain, wantDeleted: all, wantLists: 2, wantNamed: "rootfs.ext4.zstd",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.arrange != nil {
				tc.arrange(tc.bucket)
			}
			var wantDeleted []string
			for _, file := range tc.wantDeleted {
				wantDeleted = append(wantDeleted, snapshotA.String()+"/"+file)
			}

			got, stop, err := deleteStoredFiles(ctx, tc.bucket, snapshotA, ownTeam, ownTemplate)

			assert.Equal(t, tc.want, got)
			assert.Equal(t, tc.wantStop, stop, "whether the call must send storage nothing more")
			assert.Equal(t, wantDeleted, tc.bucket.deletes)
			assert.Equal(t, tc.wantLists, tc.bucket.lists)
			switch {
			case tc.wantErr != nil:
				require.ErrorIs(t, err, tc.wantErr)
			case tc.wantNamed != "":
				require.ErrorContains(t, err, snapshotA.String()+"/"+tc.wantNamed)
			default:
				require.NoError(t, err)
			}
			if tc.wantAlso != nil {
				require.ErrorIs(t, err, tc.wantAlso)
			}
			cancel()
			for _, received := range tc.bucket.contexts {
				require.Error(t, received.Err(), "storage gets a context that ends with the call")
			}
		})
	}

	// The call ends at one of four moments, by a cancel or by a deadline that
	// passes before its context says so. Storage is sent nothing after it.
	for moment, tc := range map[string]struct {
		// at has endCall run at the moment.
		at          func(b *memoryBucket, endCall func())
		want        storagepb.SnapshotFilesOutcome
		wantDeleted []string
		wantLists   int
		// wantAlso is reported beside the end of the call.
		wantAlso error
	}{
		"before the first list": {
			at: func(_ *memoryBucket, endCall func()) { endCall() }, want: outcomeNotAttempted,
		},
		"after the first list": {
			at:   func(b *memoryBucket, endCall func()) { b.afterList = map[int]func(){1: endCall} },
			want: outcomeStorageError, wantLists: 1,
		},
		"between two deletes": {
			at:   func(b *memoryBucket, endCall func()) { b.afterDelete = map[int]func(){1: endCall} },
			want: outcomeStorageError, wantDeleted: []string{memfile}, wantLists: 1,
		},
		"after the last delete": {
			at:   func(b *memoryBucket, endCall func()) { b.afterDelete = map[int]func(){3: endCall} },
			want: outcomeStorageError, wantDeleted: []string{memfile, metadata, snapshotA.String() + "/snapfile"}, wantLists: 1,
		},
		"after a refused delete and before the next": {
			at: func(b *memoryBucket, endCall func()) {
				b.deleteErr = map[string]error{memfile: errRefused}
				b.afterDelete = map[int]func(){1: endCall}
			},
			want: outcomeStorageError, wantDeleted: []string{memfile}, wantLists: 1, wantAlso: errRefused,
		},
		"after the last delete, one of them refused,": {
			at: func(b *memoryBucket, endCall func()) {
				b.deleteErr = map[string]error{memfile: errRefused}
				b.afterDelete = map[int]func(){3: endCall}
			},
			want: outcomeStorageError, wantDeleted: []string{memfile, metadata, snapshotA.String() + "/snapfile"}, wantLists: 1, wantAlso: errRefused,
		},
	} {
		for how, wantErr := range map[string]error{
			"is cancelled": context.Canceled,
			"passes its deadline, before its context says so,": context.DeadlineExceeded,
		} {
			t.Run("a call that "+how+" "+moment+" sends storage nothing more", func(t *testing.T) {
				t.Parallel()

				deadlinePassed := false
				ctx, cancel := context.WithCancel(deadlineContext{t.Context(), &deadlinePassed})
				defer cancel()
				endCall := cancel
				if errors.Is(wantErr, context.DeadlineExceeded) {
					endCall = func() { deadlinePassed = true }
				}
				bucket := &memoryBucket{folders: threeFiles()}
				tc.at(bucket, endCall)

				got, stop, err := deleteStoredFiles(ctx, bucket, snapshotA, ownTeam, ownTemplate)

				require.ErrorIs(t, err, wantErr)
				if tc.wantAlso != nil {
					require.ErrorIs(t, err, tc.wantAlso)
				}
				assert.Equal(t, tc.want, got)
				assert.True(t, stop)
				assert.Equal(t, tc.wantDeleted, bucket.deletes)
				assert.Equal(t, tc.wantLists, bucket.lists)
			})
		}
	}

	// A complete file that is not labelled as the pause's snapshot of the named
	// team and template, listed under the name of one that is, before it and
	// after it. request is the team the request names.
	for name, tc := range map[string]struct {
		request uuid.UUID
		labels  storage.ObjectMetadata
	}{
		"another team":                  {ownTeam, labels(otherTeam.String(), pause, ownTemplate)},
		"the team's ID inside braces":   {ownTeam, labels("{"+ownTeam.String()+"}", pause, ownTemplate)},
		"the team's ID without hyphens": {ownTeam, labels(strings.ReplaceAll(ownTeam.String(), "-", ""), pause, ownTemplate)},
		"no team label":                 {ownTeam, storage.ObjectMetadata{storage.ObjectMetadataBuildOrigin: pause, storage.ObjectMetadataTemplateID: ownTemplate}},
		"another template":              {ownTeam, labels(ownTeam.String(), pause, otherTemplate)},
		"the template ID in upper case": {ownTeam, labels(ownTeam.String(), pause, strings.ToUpper(ownTemplate))},
		"no template label":             {ownTeam, storage.ObjectMetadata{storage.ObjectMetadataTeamID: ownTeam.String(), storage.ObjectMetadataBuildOrigin: pause}},
		"no origin label":               {ownTeam, storage.ObjectMetadata{storage.ObjectMetadataTeamID: ownTeam.String(), storage.ObjectMetadataTemplateID: ownTemplate}},
		"the origin in upper case":      {ownTeam, labels(ownTeam.String(), strings.ToUpper(pause), ownTemplate)},
		"a checkpoint's label":          {ownTeam, labels(ownTeam.String(), string(storage.ObjectOriginSnapshotTemplate), ownTemplate)},
		"a template build's label":      {ownTeam, labels(ownTeam.String(), string(storage.ObjectOriginTemplateBuild), ownTemplate)},
		"a build layer's label":         {ownTeam, labels(ownTeam.String(), string(storage.ObjectOriginTemplateBuildCache), ownTemplate)},
		"no labels":                     {ownTeam, nil},
		// A missing label is no team, never the zero team.
		"no team label, for a request that names the zero team": {
			uuid.Nil, storage.ObjectMetadata{storage.ObjectMetadataBuildOrigin: pause, storage.ObjectMetadataTemplateID: ownTemplate},
		},
	} {
		t.Run("a complete file with "+name+": nothing is deleted", func(t *testing.T) {
			t.Parallel()

			good := object(snapshotA, "memfile", labels(tc.request.String(), pause, ownTemplate))
			other := object(snapshotA, "memfile", tc.labels)
			unfinished := storage.BuildObject{Name: snapshotA.String() + "/rootfs.ext4.zstd", Unfinished: true}
			for _, files := range [][]storage.BuildObject{{good, other, unfinished}, {unfinished, other, good}} {
				bucket := &memoryBucket{folders: folders{snapshotA: files}}

				got, stop, err := deleteStoredFiles(t.Context(), bucket, snapshotA, tc.request, ownTemplate)

				require.ErrorContains(t, err, other.Name)
				assert.Equal(t, outcomeLabelMismatch, got)
				assert.False(t, stop)
				assert.Empty(t, bucket.deletes)
				assert.Equal(t, 1, bucket.lists)
			}
		})
	}

	t.Run("a request with no template ID matches no file, also one without a template label", func(t *testing.T) {
		t.Parallel()

		bucket := &memoryBucket{folders: folders{snapshotA: {object(snapshotA, "memfile", storage.ObjectMetadata{
			storage.ObjectMetadataTeamID: ownTeam.String(), storage.ObjectMetadataBuildOrigin: pause,
		})}}}

		got, _, err := deleteStoredFiles(t.Context(), bucket, snapshotA, ownTeam, "")

		require.ErrorContains(t, err, snapshotA.String()+"/memfile")
		assert.Equal(t, outcomeLabelMismatch, got)
		assert.Empty(t, bucket.deletes)
	})
}

// The line an operator reads for a snapshot that is not gone: the snapshot,
// its outcome and the file that caused it. A snapshot that is gone leaves none.
//
//nolint:paralleltest // replaces the global logger to read what the node logs
func TestDeleteSnapshotsLogsWhatIsNotGone(t *testing.T) {
	core, logs := observer.New(zap.DebugLevel)
	t.Cleanup(logger.ReplaceGlobals(t.Context(), logger.NewTracedLoggerFromCore(core)))
	bucket := &memoryBucket{folders: folders{
		snapshotA: {object(snapshotA, "memfile", labels(otherTeam.String(), pause, ownTemplate))},
		snapshotB: pauseFiles(snapshotB, "memfile"),
	}}

	results := deleteSnapshots(t.Context(), bucket, nobodyBusy, nil, time.Now(), snapshotFiles(snapshotA, snapshotB))

	require.Equal(t, outcomes{outcomeLabelMismatch, outcomeGone}, outcomesOf(results))
	lines := logs.FilterMessage("a snapshot's files are not gone").All()
	require.Len(t, lines, 1)
	assert.Equal(t, zap.WarnLevel, lines[0].Level)
	fields := lines[0].ContextMap()
	assert.Equal(t, snapshotA.String(), fields["build.id"])
	assert.Equal(t, outcomeLabelMismatch.String(), fields["outcome"])
	assert.Contains(t, fields["error"], snapshotA.String()+"/memfile")
}

func snapshotFiles(ids ...uuid.UUID) []*storagepb.SnapshotFiles {
	snapshots := make([]*storagepb.SnapshotFiles, 0, len(ids))
	for _, id := range ids {
		snapshots = append(snapshots, storagepb.SnapshotFiles_builder{
			BuildId:    id.String(),
			TeamId:     ownTeam.String(),
			TemplateId: ownTemplate,
		}.Build())
	}

	return snapshots
}

func outcomesOf(results []*storagepb.SnapshotFilesResult) outcomes {
	got := make(outcomes, 0, len(results))
	for _, result := range results {
		got = append(got, result.GetOutcome())
	}

	return got
}

func buildIDsOf(results []*storagepb.SnapshotFilesResult) []string {
	got := make([]string, 0, len(results))
	for _, result := range results {
		got = append(got, result.GetBuildId())
	}

	return got
}

// threeSnapshots is a bucket with the folders of snapshots A, B and C, which
// hold one, two and one file of a pause.
func threeSnapshots() *memoryBucket {
	return &memoryBucket{folders: folders{
		snapshotA: pauseFiles(snapshotA, "memfile"),
		snapshotB: pauseFiles(snapshotB, "memfile", "snapfile"),
		snapshotC: pauseFiles(snapshotC, "memfile"),
	}}
}

func nobodyBusy(string) (storagepb.SnapshotFilesOutcome, bool) { return 0, false }

func TestDeleteSnapshots(t *testing.T) {
	t.Parallel()

	t.Run("each entry is answered in the request's order, with its build ID", func(t *testing.T) {
		t.Parallel()

		bucket := threeSnapshots()
		bucket.folders[snapshotB] = []storage.BuildObject{object(snapshotB, "memfile", nil)}
		bucket.folders[snapshotA][0].Kept = true

		results := deleteSnapshots(t.Context(), bucket, nobodyBusy, nil, time.Now(), snapshotFiles(snapshotC, snapshotB, snapshotA))

		assert.Equal(t, []string{snapshotC.String(), snapshotB.String(), snapshotA.String()}, buildIDsOf(results))
		assert.Equal(t, outcomes{outcomeGone, outcomeLabelMismatch, outcomeKeptCopies}, outcomesOf(results))
	})

	t.Run("a snapshot this process may still write or reads gets no request to storage", func(t *testing.T) {
		t.Parallel()

		bucket := threeSnapshots()
		busy := func(buildID string) (storagepb.SnapshotFilesOutcome, bool) {
			switch buildID {
			case snapshotB.String():
				return outcomeStillWritten, true
			case snapshotC.String():
				return outcomeInUse, true
			}

			return 0, false
		}

		results := deleteSnapshots(t.Context(), bucket, busy, nil, time.Now(), snapshotFiles(snapshotA, snapshotB, snapshotC))

		assert.Equal(t, outcomes{outcomeGone, outcomeStillWritten, outcomeInUse}, outcomesOf(results))
		assert.Equal(t, 2, bucket.lists, "only the first snapshot is listed")
		assert.Len(t, bucket.folders[snapshotB], 2)
		assert.Len(t, bucket.folders[snapshotC], 1)
	})

	// The second snapshot's writer or reader arrives while storage answers the
	// list that shows its folder empty, which is the call's fourth list.
	for name, late := range map[string]storagepb.SnapshotFilesOutcome{
		"a writer that arrives while the folder is emptied: still written, not gone": outcomeStillWritten,
		"a reader that arrives while the folder is emptied: in use, not gone":        outcomeInUse,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			bucket := threeSnapshots()
			arrived := false
			bucket.afterList = map[int]func(){4: func() { arrived = true }}
			busy := func(buildID string) (storagepb.SnapshotFilesOutcome, bool) {
				if arrived && buildID == snapshotB.String() {
					return late, true
				}

				return 0, false
			}

			results := deleteSnapshots(t.Context(), bucket, busy, nil, time.Now(), snapshotFiles(snapshotA, snapshotB, snapshotC))

			assert.Equal(t, outcomes{outcomeGone, late, outcomeGone}, outcomesOf(results))
		})
	}

	t.Run("storage that keeps what is deleted costs one file and ends the call", func(t *testing.T) {
		t.Parallel()

		bucket := threeSnapshots()
		bucket.softDelete = true
		var asked []string
		busy := func(buildID string) (storagepb.SnapshotFilesOutcome, bool) {
			asked = append(asked, buildID)

			return outcomeStillWritten, buildID == snapshotB.String()
		}

		results := deleteSnapshots(t.Context(), bucket, busy, nil, time.Now(), snapshotFiles(snapshotC, snapshotA, snapshotB))

		assert.Equal(t, []string{snapshotC.String(), snapshotA.String(), snapshotB.String()}, buildIDsOf(results))
		assert.Equal(t, outcomes{outcomeKeptCopies, outcomeNotAttempted, outcomeNotAttempted}, outcomesOf(results))
		assert.Equal(t, []string{snapshotC.String() + "/memfile"}, bucket.deletes)
		assert.Equal(t, []string{snapshotC.String()}, asked, "an entry reached after the stop is not looked at, also a busy one")

		again := deleteSnapshots(t.Context(), bucket, nobodyBusy, nil, time.Now(), snapshotFiles(snapshotC, snapshotA, snapshotB))

		assert.Equal(t, outcomes{outcomeKeptCopies, outcomeKeptCopies, outcomeNotAttempted}, outcomesOf(again))
		assert.Equal(t, []string{snapshotC.String() + "/memfile", snapshotA.String() + "/memfile"}, bucket.deletes)
	})

	for name, tc := range map[string]struct {
		firstList error
		want      outcomes
		wantLists int
	}{
		"a list that storage refuses for one snapshot does not end the call": {
			firstList: errRefused, want: outcomes{outcomeStorageError, outcomeGone, outcomeGone}, wantLists: 5,
		},
		"a list that storage does not answer in time ends the call": {
			firstList: errNoAnswer, want: outcomes{outcomeStorageError, outcomeNotAttempted, outcomeNotAttempted}, wantLists: 1,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			bucket := threeSnapshots()
			bucket.listErr = map[int]error{1: tc.firstList}

			results := deleteSnapshots(t.Context(), bucket, nobodyBusy, nil, time.Now(), snapshotFiles(snapshotA, snapshotB, snapshotC))

			assert.Equal(t, tc.want, outcomesOf(results))
			assert.Equal(t, tc.wantLists, bucket.lists)
		})
	}

	for name, tc := range map[string]struct {
		// age is how old the caller's decision is when the call begins.
		age time.Duration
		// firstLookTakes and firstListTakes are how long the first look for a
		// writer or reader and the first list take.
		firstLookTakes, firstListTakes time.Duration
		firstLookFindsAReader          bool
		want                           outcomes
		wantLooks, wantLists           int
	}{
		"a decision that is 5 minutes old starts nothing": {
			age: 5 * time.Minute, want: outcomes{outcomeNotAttempted, outcomeNotAttempted, outcomeNotAttempted},
		},
		"a decision a nanosecond younger starts every snapshot": {
			age: 5*time.Minute - time.Nanosecond, want: outcomes{outcomeGone, outcomeGone, outcomeGone}, wantLooks: 6, wantLists: 6,
		},
		"a decision that turns 5 minutes old during a snapshot's look, which finds nobody: storage is asked nothing": {
			age: 5*time.Minute - time.Second, firstLookTakes: time.Second,
			want: outcomes{outcomeNotAttempted, outcomeNotAttempted, outcomeNotAttempted}, wantLooks: 1,
		},
		"a decision that turns 5 minutes old during a snapshot's look, which finds a reader: not started": {
			age: 5*time.Minute - time.Second, firstLookTakes: time.Second, firstLookFindsAReader: true,
			want: outcomes{outcomeNotAttempted, outcomeNotAttempted, outcomeNotAttempted}, wantLooks: 1,
		},
		"a decision that turns 5 minutes old during a snapshot's list: that one is finished, the next not started": {
			age: 5*time.Minute - time.Second, firstListTakes: time.Second,
			want: outcomes{outcomeGone, outcomeNotAttempted, outcomeNotAttempted}, wantLooks: 2, wantLists: 2,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				bucket := threeSnapshots()
				bucket.afterList = map[int]func(){1: func() { time.Sleep(tc.firstListTakes) }}
				looks := 0
				busy := func(string) (storagepb.SnapshotFilesOutcome, bool) {
					if looks++; looks == 1 {
						time.Sleep(tc.firstLookTakes)

						return outcomeInUse, tc.firstLookFindsAReader
					}

					return 0, false
				}

				results := deleteSnapshots(t.Context(), bucket, busy, nil, time.Now().Add(-tc.age), snapshotFiles(snapshotA, snapshotB, snapshotC))

				assert.Equal(t, tc.want, outcomesOf(results))
				assert.Equal(t, tc.wantLooks, looks)
				assert.Equal(t, tc.wantLists, bucket.lists)
			})
		})
	}

	// The call has ended, or ends during the first snapshot's look, which finds
	// a reader. No entry is started, and none is looked at once the call ended.
	for name, tc := range map[string]struct {
		call      func(t *testing.T) (ctx context.Context, endDuringLook func())
		wantLooks int
	}{
		"a cancelled call starts nothing and looks at nothing": {
			call: func(t *testing.T) (context.Context, func()) {
				t.Helper()
				ctx, cancel := context.WithCancel(t.Context())
				cancel()

				return ctx, func() {}
			},
		},
		"a call whose deadline has passed starts nothing and looks at nothing": {
			call: func(t *testing.T) (context.Context, func()) {
				t.Helper()
				ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
				t.Cleanup(cancel)

				return ctx, func() {}
			},
		},
		"a call past its deadline, before its context says so, starts nothing": {
			call: func(t *testing.T) (context.Context, func()) {
				t.Helper()
				passed := true

				return deadlineContext{t.Context(), &passed}, func() {}
			},
		},
		"a call that ends during a snapshot's look asks storage nothing": {
			call: func(t *testing.T) (context.Context, func()) {
				t.Helper()

				return context.WithCancel(t.Context())
			},
			wantLooks: 1,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx, endDuringLook := tc.call(t)
			bucket := threeSnapshots()
			looks := 0
			busy := func(string) (storagepb.SnapshotFilesOutcome, bool) {
				looks++
				endDuringLook()

				return outcomeInUse, true
			}

			results := deleteSnapshots(ctx, bucket, busy, nil, time.Now(), snapshotFiles(snapshotA, snapshotB, snapshotC))

			assert.Equal(t, outcomes{outcomeNotAttempted, outcomeNotAttempted, outcomeNotAttempted}, outcomesOf(results))
			assert.Zero(t, bucket.lists)
			assert.Equal(t, tc.wantLooks, looks)
		})
	}

	// The call says it has ended at one check only, and not at the checks after
	// it. The first snapshot has one file, so the checks made of the call for
	// it are, in order: before its look, after it, before the first list,
	// before the delete, before the second list, before the cache removal.
	for name, tc := range map[string]struct {
		endedAt   int
		want      outcomes
		wantLists int
	}{
		"a limit that held before a snapshot's look holds for the rest of the call": {
			endedAt: 1, want: outcomes{outcomeNotAttempted, outcomeNotAttempted, outcomeNotAttempted},
		},
		"a limit that held after a snapshot's look holds for the rest of the call": {
			endedAt: 2, want: outcomes{outcomeNotAttempted, outcomeNotAttempted, outcomeNotAttempted},
		},
		"a limit that held before a snapshot's cache removal holds for the rest of the call": {
			endedAt: 6, want: outcomes{outcomeStorageError, outcomeNotAttempted, outcomeNotAttempted}, wantLists: 2,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			bucket := threeSnapshots()
			removeCached := func(context.Context, uuid.UUID) error { return nil }

			results := deleteSnapshots(&brieflyEnded{Context: t.Context(), endedAt: tc.endedAt}, bucket, nobodyBusy, removeCached, time.Now(), snapshotFiles(snapshotA, snapshotB, snapshotC))

			assert.Equal(t, tc.want, outcomesOf(results))
			assert.Equal(t, tc.wantLists, bucket.lists)
		})
	}

	t.Run("entries that name one snapshot are each taken on their own", func(t *testing.T) {
		t.Parallel()

		bucket := threeSnapshots()
		entries := snapshotFiles(snapshotA, snapshotA, snapshotA)
		entries[0].SetTeamId(otherTeam.String())
		entries[1].SetTemplateId(otherTemplate)

		results := deleteSnapshots(t.Context(), bucket, nobodyBusy, nil, time.Now(), entries)

		assert.Equal(t, outcomes{outcomeLabelMismatch, outcomeLabelMismatch, outcomeGone}, outcomesOf(results))
		assert.Equal(t, 4, bucket.lists, "one list for each of the first two entries, two for the third")
	})

	t.Run("an entry with an ID that does not parse or with no template ID is not started, and the next one is", func(t *testing.T) {
		t.Parallel()

		bucket := threeSnapshots()
		entries := snapshotFiles(snapshotA, snapshotB, snapshotC, snapshotC)
		entries[0].SetBuildId("not-a-build-id")
		entries[1].SetTeamId("not-a-team-id")
		entries[2].SetTemplateId("")
		var asked []string
		busy := func(buildID string) (storagepb.SnapshotFilesOutcome, bool) {
			asked = append(asked, buildID)

			return 0, false
		}

		results := deleteSnapshots(t.Context(), bucket, busy, nil, time.Now(), entries)

		assert.Equal(t, []string{"not-a-build-id", snapshotB.String(), snapshotC.String(), snapshotC.String()}, buildIDsOf(results))
		assert.Equal(t, outcomes{outcomeNotAttempted, outcomeNotAttempted, outcomeNotAttempted, outcomeGone}, outcomesOf(results))
		assert.Equal(t, []string{snapshotC.String(), snapshotC.String()}, asked, "only the last entry is looked at")
		assert.Equal(t, 2, bucket.lists)
	})
}

func TestDeleteSnapshotsWithASharedCache(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		files []storage.BuildObject
		// readerArrives and callEnds happen while the folder leaves the cache.
		readerArrives, callEnds bool
		// want has one outcome for each entry: the first snapshot, and the
		// second where the call's end must keep the node from it.
		want       outcomes
		wantEvents []string
	}{
		"after its deletes: the folder leaves the cache once a list shows it empty, and the last look follows": {
			files: pauseFiles(snapshotA, "memfile"),
			want:  outcomes{outcomeGone}, wantEvents: []string{"look", "list", "delete", "list", "remove", "look"},
		},
		"a folder that storage shows empty already still leaves the cache": {
			want: outcomes{outcomeGone}, wantEvents: []string{"look", "list", "remove", "look"},
		},
		"a reader that arrives while the folder leaves the cache: in use, not gone": {
			readerArrives: true,
			want:          outcomes{outcomeInUse}, wantEvents: []string{"look", "list", "remove", "look"},
		},
		"a call that ends while the folder leaves the cache: the removal counts, the last look follows, and no entry after it": {
			callEnds: true,
			want:     outcomes{outcomeGone, outcomeNotAttempted}, wantEvents: []string{"look", "list", "remove", "look"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx, endCall := context.WithCancel(t.Context())
			defer endCall()
			var events []string
			bucket := &memoryBucket{folders: folders{snapshotA: tc.files}, events: &events}
			reader := false
			busy := func(string) (storagepb.SnapshotFilesOutcome, bool) {
				events = append(events, "look")
				if reader {
					return outcomeInUse, true
				}

				return 0, false
			}
			var removed []uuid.UUID
			removeCached := func(ctx context.Context, buildID uuid.UUID) error {
				bucket.note(ctx, "remove")
				removed = append(removed, buildID)
				reader = tc.readerArrives
				if tc.callEnds {
					endCall()
				}

				return nil
			}

			results := deleteSnapshots(ctx, bucket, busy, removeCached, time.Now(), snapshotFiles(snapshotA, snapshotB)[:len(tc.want)])

			assert.Equal(t, tc.want, outcomesOf(results))
			assert.Equal(t, tc.wantEvents, events)
			assert.Equal(t, []uuid.UUID{snapshotA}, removed)
			endCall()
			for _, received := range bucket.contexts {
				require.Error(t, received.Err(), "storage and the cache removal get a context that ends with the call")
			}
		})
	}

	t.Run("a decision that turns 5 minutes old during a snapshot does not keep its folder in the cache", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			bucket := threeSnapshots()
			bucket.afterList = map[int]func(){1: func() { time.Sleep(time.Second) }}
			var removed []uuid.UUID
			removeCached := func(_ context.Context, buildID uuid.UUID) error {
				removed = append(removed, buildID)

				return nil
			}

			results := deleteSnapshots(t.Context(), bucket, nobodyBusy, removeCached, time.Now().Add(time.Second-5*time.Minute), snapshotFiles(snapshotA, snapshotB))

			assert.Equal(t, outcomes{outcomeGone, outcomeNotAttempted}, outcomesOf(results))
			assert.Equal(t, []uuid.UUID{snapshotA}, removed)
		})
	})

	// The first snapshot does not end GONE.
	for name, tc := range map[string]struct {
		arrange func(b *memoryBucket)
		want    storagepb.SnapshotFilesOutcome
	}{
		"files that remain": {
			arrange: func(b *memoryBucket) {
				b.afterDelete = map[int]func(){1: func() { b.folders[snapshotA] = pauseFiles(snapshotA, "memfile") }}
			},
			want: outcomeFilesRemain,
		},
		"a file with another label": {
			arrange: func(b *memoryBucket) { b.folders[snapshotA] = []storage.BuildObject{object(snapshotA, "memfile", nil)} },
			want:    outcomeLabelMismatch,
		},
		"a kept copy in the first list": {
			arrange: func(b *memoryBucket) { b.folders[snapshotA][0].Kept = true },
			want:    outcomeKeptCopies,
		},
		"a list that storage refuses": {
			arrange: func(b *memoryBucket) { b.listErr = map[int]error{1: errRefused} },
			want:    outcomeStorageError,
		},
	} {
		t.Run(name+": the folder stays in the cache, and the node does not look again", func(t *testing.T) {
			t.Parallel()

			bucket := threeSnapshots()
			tc.arrange(bucket)
			looks, removals := 0, 0
			busy := func(string) (storagepb.SnapshotFilesOutcome, bool) {
				if looks++; looks == 2 {
					return outcomeStillWritten, true
				}

				return 0, false
			}
			removeCached := func(context.Context, uuid.UUID) error {
				removals++

				return nil
			}

			results := deleteSnapshots(t.Context(), bucket, busy, removeCached, time.Now(), snapshotFiles(snapshotA))

			assert.Equal(t, outcomes{tc.want}, outcomesOf(results))
			assert.Zero(t, removals)
			assert.Equal(t, 1, looks)
		})
	}

	// The first snapshot's removal fails. No look follows it.
	for name, tc := range map[string]struct {
		removalErr           error
		want                 outcomes
		wantRemoved          []uuid.UUID
		wantLooks, wantLists int
	}{
		"a removal that fails is a storage error, and the call goes on": {
			removalErr: errRefused, want: outcomes{outcomeStorageError, outcomeGone, outcomeGone},
			wantRemoved: []uuid.UUID{snapshotA, snapshotB, snapshotC}, wantLooks: 5, wantLists: 6,
		},
		"a removal that does not end in time is a storage error, and the call ends": {
			removalErr: errNoAnswer, want: outcomes{outcomeStorageError, outcomeNotAttempted, outcomeNotAttempted},
			wantRemoved: []uuid.UUID{snapshotA}, wantLooks: 1, wantLists: 2,
		},
		"a removal that the call's end cuts short is a storage error, and the call ends": {
			removalErr: errCut, want: outcomes{outcomeStorageError, outcomeNotAttempted, outcomeNotAttempted},
			wantRemoved: []uuid.UUID{snapshotA}, wantLooks: 1, wantLists: 2,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			bucket := threeSnapshots()
			looks := 0
			busy := func(string) (storagepb.SnapshotFilesOutcome, bool) {
				looks++

				return 0, false
			}
			var removed []uuid.UUID
			removeCached := func(_ context.Context, buildID uuid.UUID) error {
				removed = append(removed, buildID)
				if buildID == snapshotA {
					return tc.removalErr
				}

				return nil
			}

			results := deleteSnapshots(t.Context(), bucket, busy, removeCached, time.Now(), snapshotFiles(snapshotA, snapshotB, snapshotC))

			assert.Equal(t, tc.want, outcomesOf(results))
			assert.Equal(t, tc.wantRemoved, removed)
			assert.Equal(t, tc.wantLooks, looks)
			assert.Equal(t, tc.wantLists, bucket.lists)
		})
	}

	// The call ends while storage answers the list that shows the first
	// snapshot's folder empty, by a cancel or by a deadline that passes before
	// its context says so. A writer of that snapshot has arrived since the
	// first look.
	for name, tc := range map[string]struct {
		sharedCache bool
		want        outcomes
		wantLooks   int
	}{
		"begins no removal: the snapshot is not gone, and no look follows": {
			sharedCache: true, want: outcomes{outcomeStorageError, outcomeNotAttempted, outcomeNotAttempted}, wantLooks: 1,
		},
		"has nothing left to do on a node without a shared cache: it looks once more and answers by that look": {
			want: outcomes{outcomeStillWritten, outcomeNotAttempted, outcomeNotAttempted}, wantLooks: 2,
		},
	} {
		for how, byDeadline := range map[string]bool{"is cancelled": false, "passes its deadline": true} {
			t.Run("a call that "+how+" "+name, func(t *testing.T) {
				t.Parallel()

				deadlinePassed := false
				ctx, cancel := context.WithCancel(deadlineContext{t.Context(), &deadlinePassed})
				defer cancel()
				endCall := cancel
				if byDeadline {
					endCall = func() { deadlinePassed = true }
				}
				bucket := threeSnapshots()
				bucket.afterList = map[int]func(){2: endCall}
				looks, removals := 0, 0
				busy := func(string) (storagepb.SnapshotFilesOutcome, bool) {
					if looks++; looks == 2 {
						return outcomeStillWritten, true
					}

					return 0, false
				}
				var removeCached func(context.Context, uuid.UUID) error
				if tc.sharedCache {
					removeCached = func(context.Context, uuid.UUID) error {
						removals++

						return nil
					}
				}

				results := deleteSnapshots(ctx, bucket, busy, removeCached, time.Now(), snapshotFiles(snapshotA, snapshotB, snapshotC))

				assert.Equal(t, tc.want, outcomesOf(results))
				assert.Zero(t, removals)
				assert.Equal(t, tc.wantLooks, looks)
			})
		}
	}
}
