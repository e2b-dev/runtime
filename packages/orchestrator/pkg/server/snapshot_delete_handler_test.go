//go:build linux

package server

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldcontext"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/interfaces"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	sbxtemplate "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service/machineinfo"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/servicestatus"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	storagepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/sandbox/storage"
	orchestratorinfo "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
)

// deletingStorage is a node's storage that can list and delete a snapshot's
// files. The handler asks it nothing else.
type deletingStorage struct {
	storage.StorageProvider
	*memoryBucket
}

// deleteCallNode is a healthy node, the process "instance", whose setting for
// deletes is on and whose storage is bucket. flags is the source of the
// setting. It has no template cache: a call that is refused never reads one.
func deleteCallNode(t *testing.T, bucket *memoryBucket) (_ *Server, flags *ldtestdata.TestDataSource) {
	t.Helper()

	flags = ldtestdata.DataSource()
	flags.Update(flags.Flag(featureflags.SnapshotFileDeletesFlag.Key()).VariationForAll(true))
	client, err := featureflags.NewClientWithDatasource(flags)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.WithoutCancel(t.Context())) })

	return &Server{
		info: service.NewInfoContainer(t.Context(), "node", "version", "commit", "instance", machineinfo.MachineInfo{},
			cfg.Config{BuilderConfig: cfg.BuilderConfig{OrchestratorBaseDir: t.TempDir()}}),
		featureFlags: client,
		persistence:  deletingStorage{memoryBucket: bucket},
	}, flags
}

// withTemplateCache gives the node the cache its look at a snapshot reads.
func withTemplateCache(t *testing.T, s *Server) {
	t.Helper()

	local, _ := localStorage(t)
	_, s.templateCache = parentUploads(t, local)
}

// deleteFilesRequest is what a caller sends deleteCallNode's node about a decision
// it took now.
func deleteFilesRequest(ids ...uuid.UUID) *storagepb.DeleteSnapshotFilesRequest {
	return storagepb.DeleteSnapshotFilesRequest_builder{
		ServiceId:      "instance",
		DecidedAt:      timestamppb.Now(),
		StorageAddress: (&memoryBucket{}).BucketAddress(),
		Snapshots:      snapshotFiles(ids...),
	}.Build()
}

// Asked over a connection, so that the reason is read as a caller reads it.
// TestDeleteSnapshotFilesAnswers is the same node and request with nothing
// changed.
func TestDeleteSnapshotFilesRefuses(t *testing.T) {
	t.Parallel()

	const (
		deletesOff          = storagepb.DeleteSnapshotFilesErrorReason_DELETE_SNAPSHOT_FILES_ERROR_REASON_DELETES_OFF
		nodeNotAccepting    = storagepb.DeleteSnapshotFilesErrorReason_DELETE_SNAPSHOT_FILES_ERROR_REASON_NODE_NOT_ACCEPTING
		otherProcess        = storagepb.DeleteSnapshotFilesErrorReason_DELETE_SNAPSHOT_FILES_ERROR_REASON_OTHER_PROCESS
		decisionNotCurrent  = storagepb.DeleteSnapshotFilesErrorReason_DELETE_SNAPSHOT_FILES_ERROR_REASON_DECISION_NOT_CURRENT
		otherStorage        = storagepb.DeleteSnapshotFilesErrorReason_DELETE_SNAPSHOT_FILES_ERROR_REASON_OTHER_STORAGE
		storageNotSupported = storagepb.DeleteSnapshotFilesErrorReason_DELETE_SNAPSHOT_FILES_ERROR_REASON_STORAGE_NOT_SUPPORTED
	)
	type request = storagepb.DeleteSnapshotFilesRequest
	type refusal struct {
		change func(t *testing.T, s *Server, flags *ldtestdata.TestDataSource, r *request)
		want   storagepb.DeleteSnapshotFilesErrorReason
	}
	refusals := map[string]refusal{
		"the setting is off": {func(_ *testing.T, _ *Server, flags *ldtestdata.TestDataSource, _ *request) {
			flags.Update(flags.Flag(featureflags.SnapshotFileDeletesFlag.Key()).VariationForAll(false))
		}, deletesOff},
		"the flag source does not have the setting": {func(t *testing.T, s *Server, _ *ldtestdata.TestDataSource, _ *request) {
			t.Helper()
			client, err := featureflags.NewClientWithDatasource(ldtestdata.DataSource())
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close(context.WithoutCancel(t.Context())) })
			s.featureFlags = client
		}, deletesOff},
		"the setting's value is no boolean": {func(_ *testing.T, _ *Server, flags *ldtestdata.TestDataSource, _ *request) {
			flags.Update(flags.Flag(featureflags.SnapshotFileDeletesFlag.Key()).ValueForAll(ldvalue.String("on")))
		}, deletesOff},
		"the flag client never got its flags": {func(_ *testing.T, s *Server, _ *ldtestdata.TestDataSource, _ *request) {
			s.featureFlags = &featureflags.Client{}
		}, deletesOff},
		"the flag client lost its connection with the setting on": {func(_ *testing.T, _ *Server, flags *ldtestdata.TestDataSource, _ *request) {
			flags.UpdateStatus(interfaces.DataSourceStateInterrupted, interfaces.DataSourceErrorInfo{})
		}, deletesOff},
		"the request names another process": {func(_ *testing.T, _ *Server, _ *ldtestdata.TestDataSource, r *request) {
			r.SetServiceId("an-earlier-process")
		}, otherProcess},
		"the decision is 6 minutes old": {func(_ *testing.T, _ *Server, _ *ldtestdata.TestDataSource, r *request) {
			r.SetDecidedAt(timestamppb.New(time.Now().Add(-6 * time.Minute)))
		}, decisionNotCurrent},
		"the decision is a minute ahead": {func(_ *testing.T, _ *Server, _ *ldtestdata.TestDataSource, r *request) {
			r.SetDecidedAt(timestamppb.New(time.Now().Add(time.Minute)))
		}, decisionNotCurrent},
		"the node's storage cannot list and delete": {func(t *testing.T, s *Server, _ *ldtestdata.TestDataSource, _ *request) {
			t.Helper()
			s.persistence, _ = localStorage(t)
		}, storageNotSupported},
		"the request names a storage whose address begins with the node's": {func(_ *testing.T, _ *Server, _ *ldtestdata.TestDataSource, r *request) {
			r.SetStorageAddress((&memoryBucket{}).BucketAddress() + "-2")
		}, otherStorage},
	}
	for _, to := range []orchestratorinfo.ServiceInfoStatus{
		orchestratorinfo.ServiceInfoStatus_Draining, orchestratorinfo.ServiceInfoStatus_Unhealthy, orchestratorinfo.ServiceInfoStatus_Standby,
		orchestratorinfo.ServiceInfoStatus_ShuttingDown, orchestratorinfo.ServiceInfoStatus_NotReady,
	} {
		refusals["the node's status is "+to.String()] = refusal{func(t *testing.T, s *Server, _ *ldtestdata.TestDataSource, _ *request) {
			t.Helper()
			// The process sets these two itself. An owner asks for the others.
			if to == orchestratorinfo.ServiceInfoStatus_ShuttingDown || to == orchestratorinfo.ServiceInfoStatus_NotReady {
				s.info.SetStatus(t.Context(), to)
			} else {
				require.NoError(t, s.info.OverrideStatus(t.Context(), servicestatus.Request{Status: to, Owner: "test"}))
			}
			require.Equal(t, to, s.info.Snapshot().Status)
		}, nodeNotAccepting}
	}

	for name, tc := range refusals {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			bucket := &memoryBucket{folders: folders{snapshotA: pauseFiles(snapshotA, "memfile")}}
			s, flags := deleteCallNode(t, bucket)
			request := deleteFilesRequest(snapshotA)
			tc.change(t, s, flags, request)

			_, err := storagepb.NewSandboxStorageServiceClient(serve(t, s)).DeleteSnapshotFiles(t.Context(), request)

			answer := status.Convert(err)
			require.Equal(t, codes.FailedPrecondition, answer.Code(), answer.Message())
			require.Len(t, answer.Details(), 1)
			detail, ok := answer.Details()[0].(*storagepb.DeleteSnapshotFilesErrorDetail)
			require.True(t, ok)
			assert.Equal(t, tc.want, detail.GetReason())
			assert.Zero(t, bucket.lists, "storage gets no request")
			assert.Zero(t, s.info.OutstandingWork())
		})
	}
}

// Asked over a connection. One answer for each entry, in the request's
// order, from the node's own look at each snapshot and its own shared cache.
func TestDeleteSnapshotFilesAnswers(t *testing.T) {
	t.Parallel()

	all := []uuid.UUID{snapshotA, snapshotB, snapshotC}
	bucket := &memoryBucket{folders: folders{}}
	s, flags := deleteCallNode(t, bucket)
	withTemplateCache(t, s)
	s.config.SharedChunkCacheDir = t.TempDir()
	cached := func(id uuid.UUID) string { return filepath.Join(s.config.SharedChunkCacheDir, id.String()) }
	for _, id := range all {
		bucket.folders[id] = pauseFiles(id, "memfile", "snapfile")
		require.NoError(t, os.MkdirAll(filepath.Join(cached(id), "memfile"), 0o700))
	}
	endWrite := s.snapshotWrites.hold(snapshotB.String())
	defer endWrite()
	endUpload := cachedSnapshot(t, s.templateCache, snapshotC.String())
	defer endUpload(sbxtemplate.UploadAbandoned)
	var workDuringTheCall int64
	bucket.afterList = map[int]func(){1: func() { workDuringTheCall = s.info.OutstandingWork() }}

	client := storagepb.NewSandboxStorageServiceClient(serve(t, s))

	answer, err := client.DeleteSnapshotFiles(t.Context(), deleteFilesRequest(all...))

	require.NoError(t, err)
	assert.Equal(t, []string{snapshotA.String(), snapshotB.String(), snapshotC.String()}, buildIDsOf(answer.GetResults()))
	assert.Equal(t, outcomes{outcomeGone, outcomeStillWritten, outcomeInUse}, outcomesOf(answer.GetResults()))
	assert.Empty(t, bucket.folders[snapshotA])
	assert.NoDirExists(t, cached(snapshotA))
	for _, kept := range []uuid.UUID{snapshotB, snapshotC} {
		assert.Len(t, bucket.folders[kept], 2)
		assert.DirExists(t, cached(kept))
	}
	assert.Equal(t, int64(1), workDuringTheCall, "the call counts as the node's work while it runs")
	assert.Zero(t, s.info.OutstandingWork())
	for _, received := range bucket.contexts {
		require.Error(t, received.Err(), "storage gets a context that ends with the call")
		_, bounded := received.Deadline()
		require.True(t, bounded, "storage gets the call's deadline")
	}

	flags.Update(flags.Flag(featureflags.SnapshotFileDeletesFlag.Key()).VariationForAll(false))
	_, err = client.DeleteSnapshotFiles(t.Context(), deleteFilesRequest(snapshotB))
	assert.Equal(t, codes.FailedPrecondition, status.Code(err), "the setting is read at every call")
}

// A call is the node's work from its first statement. The node reads its
// setting before its status, and counts the call before either: a node that is
// parked while a call is refused still reported that call.
func TestDeleteSnapshotFilesIsCountedFromItsStart(t *testing.T) {
	t.Parallel()

	s, _ := deleteCallNode(t, &memoryBucket{})
	require.NoError(t, s.info.OverrideStatus(t.Context(), servicestatus.Request{Status: orchestratorinfo.ServiceInfoStatus_Standby, Owner: "test"}))
	var countedAtTheSettingsRead int64
	s.featureFlags.RegisterContextProvider(func(context.Context) ldcontext.Context {
		countedAtTheSettingsRead = s.info.OutstandingWork()

		return ldcontext.New("node")
	})

	_, err := s.DeleteSnapshotFiles(t.Context(), deleteFilesRequest(snapshotA))

	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.Equal(t, int64(1), countedAtTheSettingsRead)
	assert.Zero(t, s.info.OutstandingWork())
}

// The window's two ends, by a clock that stands still. A decision exactly at
// an end is taken, and one that is 5 minutes old starts no snapshot. The age
// that counts is that of the caller's decision, not of the request.
func TestDeleteSnapshotFilesDecisionWindow(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		decidedAgo     time.Duration
		firstListTakes time.Duration
		want           outcomes
	}{
		"5 minutes old":                           {decidedAgo: 5 * time.Minute, want: outcomes{outcomeNotAttempted, outcomeNotAttempted}},
		"a nanosecond more than 5 minutes old":    {decidedAgo: 5*time.Minute + time.Nanosecond},
		"30 seconds ahead":                        {decidedAgo: -30 * time.Second, want: outcomes{outcomeGone, outcomeGone}},
		"a nanosecond more than 30 seconds ahead": {decidedAgo: -30*time.Second - time.Nanosecond},
		"a second short of 5 minutes old, and the first list takes 2 seconds": {
			decidedAgo: 5*time.Minute - time.Second, firstListTakes: 2 * time.Second, want: outcomes{outcomeGone, outcomeNotAttempted},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			bucket := &memoryBucket{folders: folders{
				snapshotA: pauseFiles(snapshotA, "memfile"),
				snapshotB: pauseFiles(snapshotB, "memfile"),
			}}
			s, _ := deleteCallNode(t, bucket)
			withTemplateCache(t, s)

			synctest.Test(t, func(t *testing.T) {
				bucket.afterList = map[int]func(){1: func() { time.Sleep(tc.firstListTakes) }}
				request := deleteFilesRequest(snapshotA, snapshotB)
				request.SetDecidedAt(timestamppb.New(time.Now().Add(-tc.decidedAgo)))

				answer, err := s.DeleteSnapshotFiles(t.Context(), request)

				if tc.want == nil {
					require.Equal(t, codes.FailedPrecondition, status.Code(err))
					assert.Zero(t, bucket.lists)

					return
				}
				require.NoError(t, err)
				assert.Equal(t, tc.want, outcomesOf(answer.GetResults()))
			})
		})
	}
}
