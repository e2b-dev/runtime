//go:build linux

package server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	storagepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/sandbox/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
)

// The outcomes as the contract's stubs name them, so that a test does not take
// its expected value from the code it tests.
const (
	outcomeGone          = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_GONE
	outcomeNotAttempted  = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_NOT_ATTEMPTED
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

	errRefused  = errors.New("storage refused the request")
	errNoAnswer = fmt.Errorf("storage did not answer: %w", context.DeadlineExceeded)
	errCut      = fmt.Errorf("the call ended during the request: %w", context.Canceled)
)

type folders = map[uuid.UUID][]storage.BuildObject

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
}

func (b *memoryBucket) BucketAddress() string { return "https://account.example/container" }

func (b *memoryBucket) ListBuild(ctx context.Context, id uuid.UUID) ([]storage.BuildObject, error) {
	b.lists++
	b.contexts = append(b.contexts, ctx)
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
	b.contexts = append(b.contexts, ctx)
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
			want:   outcomeKeptCopies, wantStop: true, wantDeleted: []string{"memfile", "metadata.json"}, wantLists: 1,
		},
		"a refused delete and kept copies in the second list: a kept copy, and the call ends": {
			bucket: &memoryBucket{versioning: true, deleteErr: map[string]error{memfile: errRefused}, folders: threeFiles()},
			want:   outcomeKeptCopies, wantStop: true, wantDeleted: all, wantLists: 2,
		},
		"a refused last delete and kept copies before it in the second list: a kept copy, and the call ends": {
			bucket: &memoryBucket{versioning: true, deleteErr: map[string]error{snapshotA.String() + "/snapfile": errRefused}, folders: threeFiles()},
			want:   outcomeKeptCopies, wantStop: true, wantDeleted: all, wantLists: 2,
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
			want: outcomeFilesRemain, wantDeleted: all, wantLists: 2,
		},
		"an unfinished upload that the second list shows is not gone": {
			bucket: &memoryBucket{folders: threeFiles()},
			arrange: func(b *memoryBucket) {
				b.afterDelete = map[int]func(){3: func() {
					b.folders[snapshotA] = []storage.BuildObject{{Name: snapshotA.String() + "/rootfs.ext4.zstd", Unfinished: true}}
				}}
			},
			want: outcomeFilesRemain, wantDeleted: all, wantLists: 2,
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
			if tc.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.wantErr)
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
			for _, files := range [][]storage.BuildObject{{good, other}, {other, good}} {
				bucket := &memoryBucket{folders: folders{snapshotA: files}}

				got, stop, err := deleteStoredFiles(t.Context(), bucket, snapshotA, tc.request, ownTemplate)

				require.NoError(t, err)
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

		require.NoError(t, err)
		assert.Equal(t, outcomeLabelMismatch, got)
		assert.Empty(t, bucket.deletes)
	})
}
