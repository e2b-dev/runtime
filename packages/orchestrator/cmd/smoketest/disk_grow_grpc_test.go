//go:build linux && diskgrow

package smoketest

import (
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	sbxevents "github.com/e2b-dev/infra/packages/orchestrator/pkg/events"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/peerclient"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/server"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service/machineinfo"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	e2bgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

type growNode struct {
	*growEnv

	client orchestrator.SandboxServiceClient
	team   string
}

func newGrowNode(t *testing.T) (*growNode, context.Context) {
	t.Helper()
	e, ctx := newGrowEnv(t)
	e.source.Update(e.source.Flag(featureflags.SandboxEndedOnNodeFlag.Key()).BooleanFlag().VariationForAll(true))
	e.source.Update(e.source.Flag(featureflags.InPlaceCheckpointFlag.Key()).BooleanFlag().VariationForAll(true))

	infra := e.infra
	srv, err := server.New(ctx, server.ServiceConfig{
		Config: infra.config, SandboxFactory: infra.factory, Tel: telemetry.NewNoopClient(),
		NetworkPool: infra.networkPool, DevicePool: infra.devicePool, TemplateCache: infra.templateCache,
		Info:        service.NewInfoContainer(ctx, "node", "test", "test", uuid.NewString(), machineinfo.MachineInfo{}, infra.config),
		Persistence: infra.persistence, TemplateStorage: infra.templateSpec, FeatureFlags: infra.flags,
		SbxEventsService: sbxevents.NewEventsService(nil), PeerRegistry: peerclient.NopRegistry(), Uploads: e.uploads,
		DiskGrower: server.NewDiskGrower(),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = srv.Close(context.WithoutCancel(ctx)) })

	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := e2bgrpc.NewGRPCServer(telemetry.NewNoopClient())
	orchestrator.RegisterSandboxServiceServer(grpcServer, srv)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return &growNode{growEnv: e, client: orchestrator.NewSandboxServiceClient(conn), team: uuid.NewString()}, ctx
}

type nodeSandbox struct {
	*guest

	node   *growNode
	config *orchestrator.SandboxConfig
	sizeMB int64
}

// create starts buildID the way the API does. from is the sandbox a snapshot was
// taken of, nil for a new one; growToMB is 0 for a start that grows nothing.
func (n *growNode) create(t *testing.T, ctx context.Context, buildID string, from *nodeSandbox, growToMB int64) (*nodeSandbox, error) {
	t.Helper()
	tmpl, release, err := n.infra.templateCache.GetTemplatePinned(ctx, buildID, from != nil, false)
	require.NoError(t, err)
	meta, err := tmpl.Metadata()
	release()
	require.NoError(t, err)

	token := growToken
	config := &orchestrator.SandboxConfig{
		TemplateId: "disk-grow", BaseTemplateId: "disk-grow", BuildId: buildID, TeamId: n.team,
		SandboxId: "sbx" + strings.ReplaceAll(uuid.NewString(), "-", "")[:16], ExecutionId: uuid.NewString(),
		KernelVersion: meta.Template.KernelVersion, FirecrackerVersion: meta.Template.FirecrackerVersion,
		EnvdVersion: utils.MinEnvdVersionForFsGrow, EnvdAccessToken: &token,
		Vcpu: 2, RamMb: 512, MaxSandboxLength: 1, Snapshot: from != nil,
	}
	if from != nil {
		config.SandboxId, config.TotalDiskSizeMb = from.config.GetSandboxId(), from.sizeMB
	}
	req := &orchestrator.SandboxCreateRequest{Sandbox: config, StartTime: timestamppb.Now(), EndTime: timestamppb.New(time.Now().Add(time.Hour))}
	if growToMB != 0 {
		req.GrowDiskToMb = &growToMB
	}
	startCtx, cancel := context.WithTimeout(ctx, startBudget)
	defer cancel()
	resp, err := n.client.Create(startCtx, req)
	if err != nil {
		return nil, err
	}
	sbx, ok := n.infra.factory.Sandboxes.Get(config.GetSandboxId())
	require.True(t, ok)
	s := &nodeSandbox{guest: &guest{Sandbox: sbx, env: n.growEnv, release: func() {}}, node: n, config: config, sizeMB: resp.GetDiskSizeMb()}
	require.NotNil(t, resp.DiskSizeMb, "the node says which size the disk has")
	t.Cleanup(func() { s.kill(context.WithoutCancel(ctx)) })

	return s, nil
}

func (n *growNode) mustCreate(t *testing.T, ctx context.Context, buildID string, from *nodeSandbox, growToMB int64) *nodeSandbox {
	t.Helper()
	s, err := n.create(t, ctx, buildID, from, growToMB)
	require.NoError(t, err)

	return s
}

func (s *nodeSandbox) kill(ctx context.Context) {
	if live, ok := s.node.infra.factory.Sandboxes.Get(s.config.GetSandboxId()); ok && live.Runtime.ExecutionID == s.config.GetExecutionId() {
		_, _ = s.node.client.Delete(ctx, &orchestrator.SandboxDeleteRequest{SandboxId: s.config.GetSandboxId()})
	}
}

func (s *nodeSandbox) resize(ctx context.Context, executionID string, sizeMB int64) (*orchestrator.SandboxResizeDiskResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second) // the API's
	defer cancel()

	return s.node.client.ResizeDisk(ctx, &orchestrator.SandboxResizeDiskRequest{
		SandboxId: s.config.GetSandboxId(), ExecutionId: executionID, DiskSizeMb: sizeMB, PreviousDiskSizeMb: s.sizeMB,
	})
}

func (s *nodeSandbox) requireDiskSize(t *testing.T, ctx context.Context, sizeMB int64) {
	t.Helper()
	resp, err := s.node.client.DiskSize(ctx, &orchestrator.SandboxDiskSizeRequest{SandboxId: s.config.GetSandboxId(), ExecutionId: s.config.GetExecutionId()})
	require.NoError(t, err)
	require.NotNil(t, resp.DiskSizeMb)
	require.Equal(t, sizeMB, resp.GetDiskSizeMb())
}

func (s *nodeSandbox) pauseOnNode(t *testing.T, ctx context.Context, filesystemOnly bool) (string, *orchestrator.SandboxPauseResponse) {
	t.Helper()
	id := uuid.NewString()
	resp, err := s.node.client.Pause(ctx, &orchestrator.SandboxPauseRequest{SandboxId: s.config.GetSandboxId(), TemplateId: "disk-grow", BuildId: id, FilesystemOnly: filesystemOnly})
	require.NoError(t, err)

	return id, resp
}

func refusalDetail(err error) orchestrator.UserErrorCode {
	for _, detail := range status.Convert(err).Details() {
		if userError, ok := detail.(*orchestrator.UserError); ok {
			return userError.GetCode()
		}
	}

	return 0
}

func requireRefusal(t *testing.T, err error, code codes.Code, detail orchestrator.UserErrorCode) {
	t.Helper()
	require.Error(t, err)
	t.Logf("refused: %v, detail %s", err, refusalDetail(err))
	require.Equal(t, code, status.Code(err))
	require.Equal(t, detail, refusalDetail(err))
}

func TestDiskGrowNodeLive(t *testing.T) { //nolint:paralleltest,tparallel // shares one infrastructure
	n, ctx := newGrowNode(t)
	build := n.template(t, ctx, growable)
	for name, filesystemOnly := range map[string]bool{"memory": false, "filesystem": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := n.mustCreate(t, ctx, build, nil, 0)
			before := s.sizeMB
			require.Equal(t, before*mib, s.deviceSize(t, ctx))
			old := s.writeData(t, ctx, "before", 2)
			target := before + 4096

			start := time.Now()
			resp, err := s.resize(ctx, s.config.GetExecutionId(), target)
			require.NoError(t, err)
			t.Logf("ResizeDisk %d to %d MiB in %s", before, target, time.Since(start))
			require.Equal(t, target, resp.GetDiskSizeMb())
			s.requireDiskSize(t, ctx, target)
			require.Equal(t, target*mib, s.deviceSize(t, ctx))
			s.requireFilled(t, ctx, target*mib)
			sum := s.writeData(t, ctx, "grown", 24) // more than the disk had

			resp, err = s.resize(ctx, s.config.GetExecutionId(), before)
			require.NoError(t, err, "less than the disk has is answered with its size")
			require.Equal(t, target, resp.GetDiskSizeMb())

			id, paused := s.pauseOnNode(t, ctx, filesystemOnly)
			require.Equal(t, target, paused.GetDiskSizeMb())
			s.sizeMB = target
			next := n.mustCreate(t, ctx, id, s, 0)
			require.Equal(t, target, next.sizeMB)
			require.Equal(t, target*mib, next.deviceSize(t, ctx))
			next.requireFilled(t, ctx, target*mib)
			next.checkData(t, ctx, "before", old)
			next.checkData(t, ctx, "grown", sum)
			s.requireDiskSize(t, ctx, target) // the execution that was paused
		})
	}
}

// The API takes these steps for a disk that cannot grow while mounted.
func TestDiskGrowNodeRestart(t *testing.T) { //nolint:paralleltest // switches a flag of the node
	n, ctx := newGrowNode(t)
	s := n.mustCreate(t, ctx, n.template(t, ctx, asBuiltToday), nil, 0)
	before, target := s.sizeMB, s.sizeMB+4096
	sum := s.writeData(t, ctx, "before", 6)
	_, err := s.resize(ctx, s.config.GetExecutionId(), target)
	requireRefusal(t, err, codes.FailedPrecondition, orchestrator.UserErrorCode_DISK_RESIZE_RESTART_REQUIRED)
	s.requireDiskSize(t, ctx, before)

	id, paused := s.pauseOnNode(t, ctx, true)
	require.Equal(t, before, paused.GetDiskSizeMb())
	require.True(t, paused.GetFilesystemOnly())

	_, err = n.create(t, ctx, id, s, moreThanFits(t, n.infra))
	requireRefusal(t, err, codes.FailedPrecondition, 0) // another node may have room
	_, err = n.create(t, ctx, id, s, before-1)
	requireRefusal(t, err, codes.InvalidArgument, orchestrator.UserErrorCode_SANDBOX_CREATE_REFUSED)
	n.setGrowth(false)
	_, err = n.create(t, ctx, id, s, target)
	requireRefusal(t, err, codes.FailedPrecondition, 0) // it may be on for another node
	n.setGrowth(true)

	start := time.Now()
	next := n.mustCreate(t, ctx, id, s, target)
	t.Logf("started with %d instead of %d MiB in %s", target, before, time.Since(start))
	require.Equal(t, target, next.sizeMB)
	require.Equal(t, target*mib, next.deviceSize(t, ctx))
	next.requireFilled(t, ctx, target*mib)
	next.checkData(t, ctx, "before", sum)
	next.writeData(t, ctx, "after", 24)

	_, err = next.resize(ctx, s.config.GetExecutionId(), target+1024)
	requireRefusal(t, err, codes.NotFound, 0) // a late request for the run before
	next.requireDiskSize(t, ctx, target)

	inMemory, _ := next.pauseOnNode(t, ctx, false)
	_, err = n.create(t, ctx, inMemory, next, target+1024)
	requireRefusal(t, err, codes.FailedPrecondition, orchestrator.UserErrorCode_SANDBOX_CREATE_REFUSED)
	plain := n.mustCreate(t, ctx, inMemory, next, 0)
	plain.checkData(t, ctx, "before", sum)
}

func (n *growNode) setGrowth(on bool) {
	n.source.Update(n.source.Flag(featureflags.SandboxDiskGrowthFlag.Key()).BooleanFlag().VariationForAll(on))
}

// TestDiskGrowNodeRefusals are the refusals the API draws conclusions from. None
// of them changes the disk.
func TestDiskGrowNodeRefusals(t *testing.T) { //nolint:paralleltest // switches a flag of the node
	n, ctx := newGrowNode(t)
	s := n.mustCreate(t, ctx, n.template(t, ctx, growable), nil, 0)
	before, execution := s.sizeMB, s.config.GetExecutionId()

	_, err := s.resize(ctx, execution, moreThanFits(t, n.infra))
	requireRefusal(t, err, codes.ResourceExhausted, 0)
	_, err = s.resize(ctx, uuid.NewString(), before+1024)
	requireRefusal(t, err, codes.NotFound, 0)
	_, err = s.resize(ctx, "", before+1024)
	requireRefusal(t, err, codes.NotFound, 0)
	_, err = s.resize(ctx, execution, -1)
	requireRefusal(t, err, codes.InvalidArgument, 0)
	n.setGrowth(false)
	_, err = s.resize(ctx, execution, before+1024)
	requireRefusal(t, err, codes.Unimplemented, 0)
	n.setGrowth(true)
	s.requireDiskSize(t, ctx, before)
	require.Equal(t, before*mib, s.deviceSize(t, ctx))

	// While a checkpoint captures the disk. The guest stands still for most of
	// that time, so the request has to arrive just before.
	var mu sync.Mutex
	answers := map[string]int{}
	captured := false
	for round := 0; round < 12 && !captured; round++ {
		s.sh(t, ctx, "head -c 96M /dev/urandom > /dirty && sync")
		done := make(chan struct{})
		var wg sync.WaitGroup
		for range 6 {
			wg.Go(func() {
				for {
					_, err := s.resize(ctx, execution, before)
					mu.Lock()
					answers[status.Code(err).String()+" "+refusalDetail(err).String()]++
					captured = captured || refusalDetail(err) == orchestrator.UserErrorCode_CHECKPOINT_IN_PROGRESS
					mu.Unlock()
					select {
					case <-done:
						return
					default:
					}
				}
			})
		}
		resp, err := n.client.Checkpoint(ctx, &orchestrator.SandboxCheckpointRequest{SandboxId: s.config.GetSandboxId(), BuildId: uuid.NewString(), FilesystemOnly: true})
		close(done)
		wg.Wait()
		require.NoError(t, err)
		assert.Equal(t, before, resp.GetDiskSizeMb())
	}
	t.Logf("answers during checkpoints: %v", answers)
	require.True(t, captured, "no request met the capture")
	s.requireDiskSize(t, ctx, before)
}

func TestDiskGrowNodeEnds(t *testing.T) { //nolint:paralleltest,tparallel // shares one infrastructure
	n, ctx := newGrowNode(t)
	build := n.template(t, ctx, growable)
	for name, end := range map[string]func(t *testing.T, s *nodeSandbox){
		"by itself": func(_ *testing.T, s *nodeSandbox) {
			// Nobody is left to answer it.
			short, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			_, _ = s.try(short, "systemctl reboot --force --force")
		},
		"killed": func(t *testing.T, s *nodeSandbox) {
			t.Helper()
			_, err := n.client.Delete(ctx, &orchestrator.SandboxDeleteRequest{SandboxId: s.config.GetSandboxId()})
			require.NoError(t, err)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := n.mustCreate(t, ctx, build, nil, 0)
			target := s.sizeMB + 2048
			_, err := s.resize(ctx, s.config.GetExecutionId(), target)
			require.NoError(t, err)
			end(t, s)

			listed := func() *orchestrator.RunningSandbox {
				resp, err := n.client.List(ctx, &emptypb.Empty{})
				if !assert.NoError(t, err) { //nolint:testifylint // polled
					return nil
				}
				for _, entry := range resp.GetSandboxes() {
					if entry.GetExecutionId() == s.config.GetExecutionId() {
						return entry
					}
				}

				return nil
			}
			if name == "by itself" {
				require.Eventually(t, func() bool { return listed().GetEnded() }, 60*time.Second, 100*time.Millisecond)
				entry := listed()
				t.Logf("listed as ended: %v", entry)
				require.Equal(t, target, entry.GetDiskSizeMb())
			} else {
				require.Eventually(t, func() bool { return listed() == nil }, 60*time.Second, 100*time.Millisecond)
			}
			require.Eventually(t, func() bool {
				resp, err := n.client.DiskSize(ctx, &orchestrator.SandboxDiskSizeRequest{SandboxId: s.config.GetSandboxId(), ExecutionId: s.config.GetExecutionId()})

				return err == nil && resp.GetDiskSizeMb() == target
			}, 30*time.Second, 100*time.Millisecond)
		})
	}
}

// Whatever a resize got done before its answer was lost, the node has to tell
// the size the disk really has.
func TestDiskGrowNodeLostAnswers(t *testing.T) { //nolint:paralleltest,tparallel // shares one infrastructure
	n, ctx := newGrowNode(t)
	build := n.template(t, ctx, growable)
	delays := []time.Duration{20 * time.Millisecond, 80 * time.Millisecond, 160 * time.Millisecond, 240 * time.Millisecond}

	reported := func(t *testing.T, s *nodeSandbox) int64 {
		t.Helper()
		var sizeMB int64
		require.Eventually(t, func() bool {
			resp, err := n.client.DiskSize(ctx, &orchestrator.SandboxDiskSizeRequest{SandboxId: s.config.GetSandboxId(), ExecutionId: s.config.GetExecutionId()})
			sizeMB = resp.GetDiskSizeMb()

			return err == nil && sizeMB != 0
		}, 30*time.Second, 20*time.Millisecond)

		return sizeMB
	}

	for _, delay := range delays {
		// Started in turn: the node limits how many start at a time.
		kept, killed := n.mustCreate(t, ctx, build, nil, 0), n.mustCreate(t, ctx, build, nil, 0)
		t.Run("caller gives up after "+delay.String(), func(t *testing.T) {
			t.Parallel()
			s := kept
			sum := s.writeData(t, ctx, "before", 2)
			before, target := s.sizeMB, s.sizeMB+4096
			short, cancel := context.WithTimeout(ctx, delay)
			_, err := s.resize(short, s.config.GetExecutionId(), target)
			cancel()
			size := reported(t, s)
			t.Logf("%v; the node reports %d MiB, it had %d", err, size, before)
			require.Equal(t, hostDiskSize(t, s.guest)/mib, size)
			require.Contains(t, []int64{before, target}, size)

			resp, err := s.resize(ctx, s.config.GetExecutionId(), target)
			require.NoError(t, err, "the same request again")
			require.Equal(t, target, resp.GetDiskSizeMb())
			require.Equal(t, target*mib, s.deviceSize(t, ctx))
			s.requireFilled(t, ctx, target*mib)
			s.checkData(t, ctx, "before", sum)
		})
		t.Run("killed after "+delay.String(), func(t *testing.T) {
			t.Parallel()
			s := killed
			before, target := s.sizeMB, s.sizeMB+4096
			answer := make(chan error, 1)
			go func() {
				_, err := s.resize(ctx, s.config.GetExecutionId(), target)
				answer <- err
			}()
			time.Sleep(delay)
			_, err := n.client.Delete(ctx, &orchestrator.SandboxDeleteRequest{SandboxId: s.config.GetSandboxId()})
			require.NoError(t, err)
			err = <-answer
			size := reported(t, s)
			t.Logf("%v; the node reports %d MiB, it had %d", err, size, before)
			settled, ok := s.DiskSizeMB()
			require.True(t, ok)
			require.Equal(t, settled, size)
			require.Contains(t, []int64{before, target}, size)
		})
	}
}
