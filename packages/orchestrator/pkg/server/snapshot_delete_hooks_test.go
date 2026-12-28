//go:build linux

package server

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	sbxtemplate "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	storagepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/sandbox/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// cachedSnapshot caches a snapshot under the text id, as a pause does before
// its upload has ended, and returns what ends that upload. Until then the
// upload's pin holds the snapshot.
func cachedSnapshot(t *testing.T, cache *sbxtemplate.Cache, id string) (endUpload func(sbxtemplate.UploadOutcome)) {
	t.Helper()

	memfileHeader, rootfsHeader := utils.NewSetOnce[*header.Header](), utils.NewSetOnce[*header.Header]()
	require.NoError(t, memfileHeader.SetValue(parentsHeader(t, uuid.Nil)))
	require.NoError(t, rootfsHeader.SetValue(parentsHeader(t, uuid.Nil)))
	dir := t.TempDir()
	endUpload, err := cache.AddSnapshot(t.Context(), id, sbxtemplate.SnapshotLineage{Origin: storage.ObjectOriginPause},
		memfileHeader, rootfsHeader,
		sbxtemplate.NewLocalFileLink(filepath.Join(dir, "snapfile")), sbxtemplate.NewLocalFileLink(filepath.Join(dir, "metadata.json")),
		&build.NoDiff{}, &build.NoDiff{}, nil, nil, time.Time{}, nil)
	require.NoError(t, err)

	return endUpload
}

// The write set and the template cache are the real ones.
func TestSnapshotBusy(t *testing.T) {
	t.Parallel()

	persistence, _ := localStorage(t)
	_, cache := parentUploads(t, persistence)
	s := &Server{templateCache: cache}
	notBusy := func(id uuid.UUID) {
		t.Helper()
		_, busy := s.snapshotBusy(id.String())
		assert.False(t, busy)
	}
	busyWith := func(want storagepb.SnapshotFilesOutcome, id uuid.UUID) {
		t.Helper()
		outcome, busy := s.snapshotBusy(id.String())
		assert.True(t, busy)
		assert.Equal(t, want, outcome)
	}

	notBusy(snapshotA)

	endCall := s.snapshotWrites.hold(strings.ToUpper(snapshotA.String()))
	endWriter := s.snapshotWrites.hold(snapshotA.String())
	endUpload := cachedSnapshot(t, cache, snapshotA.String())
	busyWith(outcomeStillWritten, snapshotA)
	notBusy(snapshotC)
	endCall()
	busyWith(outcomeStillWritten, snapshotA)
	endWriter()
	busyWith(outcomeInUse, snapshotA)

	endUpload(sbxtemplate.UploadFailed)
	require.Contains(t, cache.Items(), snapshotA.String(), "the snapshot is still in the cache")
	notBusy(snapshotA)

	upperCase := strings.ToUpper(snapshotB.String())
	endUpload = cachedSnapshot(t, cache, upperCase)
	busyWith(outcomeInUse, snapshotB)
	cache.Invalidate(upperCase)
	require.NotContains(t, cache.Items(), upperCase)
	busyWith(outcomeInUse, snapshotB)
	endUpload(sbxtemplate.UploadAbandoned)
	notBusy(snapshotB)
}

func TestCachedBuildRemover(t *testing.T) {
	t.Parallel()

	assert.Nil(t, (&Server{}).cachedBuildRemover(), "a node without a shared cache path has no removal")

	root := t.TempDir()
	for _, id := range []uuid.UUID{snapshotA, snapshotB} {
		require.NoError(t, os.MkdirAll(filepath.Join(root, id.String(), "memfile"), 0o700))
	}
	s := &Server{config: cfg.Config{BuilderConfig: cfg.BuilderConfig{SharedChunkCacheDir: root}}}

	require.NoError(t, s.cachedBuildRemover()(t.Context(), snapshotA))

	assert.NoDirExists(t, filepath.Join(root, snapshotA.String()))
	assert.DirExists(t, filepath.Join(root, snapshotB.String()))

	ended, end := context.WithCancel(t.Context())
	end()
	require.ErrorIs(t, s.cachedBuildRemover()(ended, snapshotB), context.Canceled)
	assert.DirExists(t, filepath.Join(root, snapshotB.String()), "a call that has ended begins no removal")
}

// A removal cannot be interrupted. One that does not end is left behind, and
// answers as a request that got no answer does, which stops the call.
func TestRemoveWithin(t *testing.T) {
	t.Parallel()

	t.Run("a removal that ends in time answers for itself", func(t *testing.T) {
		t.Parallel()

		s := &Server{}
		require.NoError(t, s.removeWithin(t.Context(), func() error { return nil }))
		err := s.removeWithin(t.Context(), func() error { return errRefused })
		require.ErrorIs(t, err, errRefused)
		assert.False(t, unanswered(err))
	})

	t.Run("a call that has ended begins no removal", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			ctx, endCall := context.WithCancel(t.Context())
			endCall()
			begun := false

			err := (&Server{}).removeWithin(ctx, func() error {
				begun = true

				return nil
			})

			synctest.Wait()
			require.ErrorIs(t, err, context.Canceled)
			assert.False(t, begun)
		})
	})

	t.Run("a call that ends after the node's check and before the removal's start begins no removal", func(t *testing.T) {
		t.Parallel()

		s := &Server{}
		begun := false
		err := s.removeWithin(&brieflyEnded{Context: t.Context(), endedAt: 2}, func() error {
			begun = true

			return nil
		})

		require.ErrorIs(t, err, context.Canceled)
		assert.False(t, begun)
		require.NoError(t, s.removeWithin(t.Context(), func() error { return nil }), "the next removal can begin")
	})

	t.Run("while a removal that was left behind has not ended, no other begins", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			s := &Server{}
			share := make(chan struct{})
			require.ErrorIs(t, s.removeWithin(t.Context(), func() error {
				<-share

				return nil
			}), context.DeadlineExceeded)

			begun := false
			err := s.removeWithin(t.Context(), func() error {
				begun = true

				return nil
			})

			synctest.Wait()
			require.Error(t, err)
			assert.False(t, unanswered(err), "the call goes on: its other snapshots can still leave storage")
			assert.False(t, begun)

			close(share)
			synctest.Wait()
			require.NoError(t, s.removeWithin(t.Context(), func() error { return nil }))
		})
	})

	for name, tc := range map[string]struct {
		callEndsAfter time.Duration
		wantErr       error
		wantAfter     time.Duration
	}{
		"its time is up":                      {wantErr: context.DeadlineExceeded, wantAfter: time.Minute},
		"the call is cancelled":               {callEndsAfter: 10 * time.Second, wantErr: context.Canceled, wantAfter: 10 * time.Second},
		"its time is up before the call ends": {callEndsAfter: time.Minute + time.Second, wantErr: context.DeadlineExceeded, wantAfter: time.Minute},
	} {
		t.Run("a removal that does not end is left behind when "+name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				ctx, endCall := context.WithCancel(t.Context())
				defer endCall()
				if tc.callEndsAfter > 0 {
					time.AfterFunc(tc.callEndsAfter, endCall)
				}
				never := make(chan struct{})
				defer close(never)
				began := time.Now()

				err := (&Server{}).removeWithin(ctx, func() error {
					<-never

					return nil
				})

				require.ErrorIs(t, err, tc.wantErr)
				assert.True(t, unanswered(err))
				assert.Equal(t, tc.wantAfter, time.Since(began))
			})
		})
	}
}
