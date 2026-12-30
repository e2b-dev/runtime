//go:build linux && diskgrow

package smoketest

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	sbxevents "github.com/e2b-dev/infra/packages/orchestrator/pkg/events"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/peerclient"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/server"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service/machineinfo"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	e2bgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

type growNode struct {
	*growEnv

	client  orchestrator.SandboxServiceClient
	team    string
	grower  *faultyGrower
	uploads *heldUploads
}

// faultyGrower is the node's own DiskGrower with a fault put in where a test
// asks for one, by what the resize has done and not by the time it took.
type faultyGrower struct {
	server.DiskGrower

	mu     sync.Mutex
	faults map[string]growFault // by execution
}

type growFault struct {
	// before runs in front of the resize, which has the sandbox already.
	before func()
	// onHost runs when the disk has its new size on the host, and the resize
	// then ends without the guest's half.
	onHost func()
	// after runs when the resize is over and has not answered.
	after func()
}

func (g *faultyGrower) next(s *nodeSandbox, fault growFault) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.faults == nil {
		g.faults = map[string]growFault{}
	}
	g.faults[s.config.GetExecutionId()] = fault
}

func (g *faultyGrower) GrowLive(ctx context.Context, sbx *sandbox.Sandbox, sizeBytes int64) error {
	g.mu.Lock()
	fault, ok := g.faults[sbx.Runtime.ExecutionID]
	delete(g.faults, sbx.Runtime.ExecutionID)
	g.mu.Unlock()
	if !ok {
		return g.DiskGrower.GrowLive(ctx, sbx, sizeBytes)
	}
	if fault.before != nil {
		fault.before()
	}
	var err error
	if fault.onHost != nil {
		_, err = sbx.GrowDiskForTest(ctx, sizeBytes, func() error {
			fault.onHost()

			return context.Canceled
		})
	} else {
		err = g.DiskGrower.GrowLive(ctx, sbx, sizeBytes)
	}
	if fault.after != nil {
		fault.after()
	}

	return err
}

type heldUploads struct {
	storage.StorageProvider

	mu    sync.Mutex
	holds map[string]*uploadHold // by build
}

type uploadHold struct {
	once              sync.Once
	reached, released chan struct{}
}

func (h *heldUploads) hold(buildID string) (reached <-chan struct{}, release func()) {
	hold := &uploadHold{reached: make(chan struct{}), released: make(chan struct{})}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.holds == nil {
		h.holds = map[string]*uploadHold{}
	}
	h.holds[buildID] = hold

	return hold.reached, sync.OnceFunc(func() { close(hold.released) })
}

func (h *heldUploads) wait(ctx context.Context, path string) {
	buildID, _, _ := strings.Cut(path, "/")
	h.mu.Lock()
	hold := h.holds[buildID]
	h.mu.Unlock()
	if hold == nil {
		return
	}
	hold.once.Do(func() { close(hold.reached) })
	select {
	case <-hold.released:
	case <-ctx.Done():
	}
}

func (h *heldUploads) OpenBlob(ctx context.Context, path string) (storage.Blob, error) {
	h.wait(ctx, path)

	return h.StorageProvider.OpenBlob(ctx, path)
}

func (h *heldUploads) OpenSeekable(ctx context.Context, path string) (storage.Seekable, error) {
	h.wait(ctx, path)

	return h.StorageProvider.OpenSeekable(ctx, path)
}

func newGrowNode(t *testing.T) (*growNode, context.Context) {
	t.Helper()
	e, ctx := newGrowEnv(t)
	e.source.Update(e.source.Flag(featureflags.SandboxEndedOnNodeFlag.Key()).BooleanFlag().VariationForAll(true))
	e.source.Update(e.source.Flag(featureflags.InPlaceCheckpointFlag.Key()).BooleanFlag().VariationForAll(true))

	infra, grower := e.infra, &faultyGrower{DiskGrower: server.NewDiskGrower()}
	uploads := &heldUploads{StorageProvider: infra.persistence}
	srv, err := server.New(ctx, server.ServiceConfig{
		Config: infra.config, SandboxFactory: infra.factory, Tel: telemetry.NewNoopClient(),
		NetworkPool: infra.networkPool, DevicePool: infra.devicePool, TemplateCache: infra.templateCache,
		Info:        service.NewInfoContainer(ctx, "node", "test", "test", uuid.NewString(), machineinfo.MachineInfo{}, infra.config),
		Persistence: uploads, TemplateStorage: infra.templateSpec, FeatureFlags: infra.flags,
		SbxEventsService: sbxevents.NewEventsService(nil), PeerRegistry: peerclient.NopRegistry(), Uploads: e.uploads,
		DiskGrower: grower,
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

	return &growNode{growEnv: e, client: orchestrator.NewSandboxServiceClient(conn), team: uuid.NewString(), grower: grower, uploads: uploads}, ctx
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

	// A disk that grows between its capture and the checkpoint's reply, which
	// waits for the upload. The reply is about the snapshot, in both modes.
	size := before
	for _, filesystemOnly := range []bool{false, true} {
		name := map[bool]string{false: "memory", true: "filesystem"}[filesystemOnly]
		id := uuid.NewString()
		reached, release := n.uploads.hold(id)
		t.Cleanup(release)
		type reply struct {
			resp *orchestrator.SandboxCheckpointResponse
			err  error
		}
		replied := make(chan reply, 1)
		go func() {
			resp, err := n.client.Checkpoint(ctx, &orchestrator.SandboxCheckpointRequest{SandboxId: s.config.GetSandboxId(), BuildId: id, FilesystemOnly: filesystemOnly})
			replied <- reply{resp, err}
		}()
		select {
		case <-reached:
		case r := <-replied:
			require.Fail(t, "replied without its upload", "%s: %v, %v", name, r.resp, r.err)
		}
		grown, err := s.resize(ctx, execution, size+256)
		held := len(replied) == 0
		release()
		require.NoError(t, err, name)
		require.True(t, held, "%s: the reply did not wait", name)
		require.Equal(t, size+256, grown.GetDiskSizeMb(), name)

		r := <-replied
		require.NoError(t, r.err, name)
		stored, err := n.storedRootfsHeader(ctx, id)
		require.NoError(t, err)
		require.NotNil(t, r.resp.DiskSizeMb, name)
		require.Equal(t, int64(stored.Metadata.Size), r.resp.GetDiskSizeMb()*mib, name)
		require.Equal(t, size, r.resp.GetDiskSizeMb(), "%s: the size at the capture", name)
		size += 256
		s.requireDiskSize(t, ctx, size)
	}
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

func (s *nodeSandbox) unfinished(t *testing.T, ctx context.Context, sizeMB int64) {
	t.Helper()
	s.node.grower.next(s, growFault{onHost: func() {}})
	filesystem := s.filesystemSize(t, ctx)
	_, err := s.resize(ctx, s.config.GetExecutionId(), sizeMB)
	require.Error(t, err)
	t.Logf("the resize lost after the host's half: %v", err)
	s.requireDiskSize(t, ctx, sizeMB)
	require.Equal(t, sizeMB*mib, hostDiskSize(t, s.guest))
	require.Equal(t, filesystem, s.filesystemSize(t, ctx), "the filesystem did not grow")
}

func (s *nodeSandbox) filesystemSize(t *testing.T, ctx context.Context) string {
	t.Helper()

	return s.sh(t, ctx, "dumpe2fs -h /dev/vda 2>/dev/null | grep '^Block count:'")
}

// A request for the size the disk has already finishes the grow.
func (s *nodeSandbox) requireRepaired(t *testing.T, ctx context.Context, sizeMB int64) {
	t.Helper()
	resp, err := s.resize(ctx, s.config.GetExecutionId(), sizeMB)
	require.NoError(t, err, "the same size again")
	require.Equal(t, sizeMB, resp.GetDiskSizeMb())
	require.Equal(t, sizeMB*mib, s.deviceSize(t, ctx))
	s.requireFilled(t, ctx, sizeMB*mib)
}

func (n *growNode) checkpoint(t *testing.T, ctx context.Context, s *nodeSandbox, filesystemOnly bool) (string, int64) {
	t.Helper()
	id := uuid.NewString()
	resp, err := n.client.Checkpoint(ctx, &orchestrator.SandboxCheckpointRequest{SandboxId: s.config.GetSandboxId(), BuildId: id, FilesystemOnly: filesystemOnly})
	require.NoError(t, err)
	n.requireStoredSize(t, ctx, id, resp.DiskSizeMb)
	live, ok := n.infra.factory.Sandboxes.Get(s.config.GetSandboxId())
	require.True(t, ok)
	s.guest = &guest{Sandbox: live, env: n.growEnv, release: func() {}}

	return id, resp.GetDiskSizeMb()
}

func (n *growNode) requireStoredSize(t *testing.T, ctx context.Context, buildID string, sizeMB *int64) {
	t.Helper()
	require.NotNil(t, sizeMB)
	stored, err := n.storedRootfsHeader(ctx, buildID)
	require.NoError(t, err)
	require.Equal(t, int64(stored.Metadata.Size), *sizeMB*mib)
}

func TestDiskGrowNodeUnfinished(t *testing.T) { //nolint:paralleltest // switches a flag of the node
	n, ctx := newGrowNode(t)
	s := n.mustCreate(t, ctx, n.template(t, ctx, growable), nil, 0)
	sum := s.writeData(t, ctx, "before", 2)
	target := s.sizeMB + 2048
	s.unfinished(t, ctx, target)

	for name, filesystemOnly := range map[string]bool{"fork": false, "template of its files": true} {
		// Off, so that no start finishes the grow by itself.
		n.setGrowth(false)
		boot := s.bootID(t, ctx)
		id, captured := n.checkpoint(t, ctx, s, filesystemOnly)
		require.Equal(t, target, captured)
		// The API starts a fork as a new sandbox too, so without Snapshot. The node
		// restores the memory of a build that has one either way.
		child := n.mustCreate(t, ctx, id, nil, 0)
		require.Equal(t, filesystemOnly, boot != child.bootID(t, ctx), "%s: a boot of its own", name)
		n.setGrowth(true)
		require.Equal(t, target, child.sizeMB)
		require.Equal(t, s.filesystemSize(t, ctx), child.filesystemSize(t, ctx), "%s: still unfinished", name)
		child.checkData(t, ctx, "before", sum)
		child.requireRepaired(t, ctx, target)
		child.checkData(t, ctx, "before", sum)
		child.writeData(t, ctx, "child", 20) // more than the disk had

		again := n.mustCreate(t, ctx, id, nil, 0)
		again.requireFilled(t, ctx, target*mib)
		again.checkData(t, ctx, "before", sum)
	}

	s.requireRepaired(t, ctx, target)
	s.checkData(t, ctx, "before", sum)
	s.writeData(t, ctx, "after", 20)
}

// The node knows the size of a grown disk without the answer of its resize.
func TestDiskGrowNodeEndsDuringAGrow(t *testing.T) { //nolint:paralleltest // shares one infrastructure
	n, ctx := newGrowNode(t)
	s := n.mustCreate(t, ctx, n.template(t, ctx, growable), nil, 0)
	target, pid := s.sizeMB+2048, firecrackerPID(t, ctx, s.guest)
	hold := make(chan struct{})
	n.grower.next(s, growFault{
		onHost: func() { assert.NoError(t, unix.Kill(pid, unix.SIGKILL)) },
		after:  func() { <-hold },
	})
	answer := make(chan error, 1)
	go func() {
		_, err := s.resize(ctx, s.config.GetExecutionId(), target)
		answer <- err
	}()

	var entry *orchestrator.RunningSandbox
	require.Eventually(t, func() bool {
		resp, err := n.client.List(ctx, &emptypb.Empty{})
		for _, e := range resp.GetSandboxes() {
			if e.GetExecutionId() == s.config.GetExecutionId() && e.GetEnded() {
				entry = e
			}
		}

		return err == nil && entry != nil
	}, 60*time.Second, 50*time.Millisecond)
	require.Empty(t, answer, "the resize has not answered")
	t.Logf("listed: %v", entry)
	require.Equal(t, target, entry.GetDiskSizeMb())
	s.requireDiskSize(t, ctx, target)
	close(hold)
	t.Logf("the resize: %v", <-answer)
	s.requireDiskSize(t, ctx, target)
}

// A resize the node accepted for one run of a sandbox must not reach the next
// run.
func TestDiskGrowNodeLateRequest(t *testing.T) { //nolint:paralleltest // shares one infrastructure
	n, ctx := newGrowNode(t)
	s := n.mustCreate(t, ctx, n.template(t, ctx, growable), nil, 0)
	before := s.sizeMB
	accepted, hold := make(chan struct{}), make(chan struct{})
	n.grower.next(s, growFault{before: func() {
		close(accepted)
		<-hold
	}})
	answer := make(chan error, 1)
	go func() {
		_, err := s.resize(ctx, s.config.GetExecutionId(), before+4096)
		answer <- err
	}()
	<-accepted
	id, paused := s.pauseOnNode(t, ctx, false)
	require.Equal(t, before, paused.GetDiskSizeMb())
	next := n.mustCreate(t, ctx, id, s, 0)
	close(hold)
	requireRefusal(t, <-answer, codes.NotFound, 0)
	next.requireDiskSize(t, ctx, before)
	s.requireDiskSize(t, ctx, before)
	require.Equal(t, before*mib, hostDiskSize(t, next.guest))
	require.Equal(t, before*mib, next.deviceSize(t, ctx))
	next.requireRepaired(t, ctx, before+1024)
}

// The reply is about the snapshot, and the disk's size stays known under the
// same execution.
func TestDiskGrowNodeCheckpointStartsAgain(t *testing.T) { //nolint:paralleltest // switches a flag of the node
	n, ctx := newGrowNode(t)
	n.source.Update(n.source.Flag(featureflags.InPlaceCheckpointFlag.Key()).BooleanFlag().VariationForAll(false))
	s := n.mustCreate(t, ctx, n.template(t, ctx, growable), nil, 0)
	size := s.sizeMB
	for range 2 {
		size += 1024
		_, err := s.resize(ctx, s.config.GetExecutionId(), size)
		require.NoError(t, err)
		lifecycle := s.LifecycleID
		_, captured := n.checkpoint(t, ctx, s, false)
		require.Equal(t, size, captured)
		s.requireDiskSize(t, ctx, size)
		require.NotEqual(t, lifecycle, s.LifecycleID, "the checkpoint started it again")
	}
}

// The shell in the jail does not find a tool the image lacks. That refuses this
// start only: the same snapshot starts as it was.
func TestDiskGrowNodeWithoutTools(t *testing.T) { //nolint:paralleltest // sets PATH
	n, ctx := newGrowNode(t)
	s := n.mustCreate(t, ctx, n.template(t, ctx, growable), nil, 0)
	sum := s.writeData(t, ctx, "before", 2)
	before := s.sizeMB
	id, _ := s.pauseOnNode(t, ctx, true)
	launcher, err := exec.LookPath("systemd-run")
	require.NoError(t, err)
	path := os.Getenv("PATH")

	for _, missing := range []string{"e2fsck", "resize2fs"} {
		dir := t.TempDir()
		script := "#!/bin/sh\nfor a in \"$@\"; do shift; [ \"$a\" = /usr/sbin/" + missing + " ] && a=/usr/sbin/not-here; set -- \"$@\" \"$a\"; done\nexec " + launcher + " \"$@\"\n"
		require.NoError(t, os.WriteFile(filepath.Join(dir, "systemd-run"), []byte(script), 0o700))
		t.Setenv("PATH", dir+":"+path)
		_, err := n.create(t, ctx, id, s, before+2048)
		requireRefusal(t, err, codes.FailedPrecondition, 0) // another node may have them
	}

	plain := n.mustCreate(t, ctx, id, s, 0)
	require.Equal(t, before, plain.sizeMB)
	require.Equal(t, before*mib, plain.deviceSize(t, ctx))
	plain.checkData(t, ctx, "before", sum)
	again, _ := plain.pauseOnNode(t, ctx, true)

	t.Setenv("PATH", path)
	grown := n.mustCreate(t, ctx, again, plain, before+2048)
	grown.requireFilled(t, ctx, (before+2048)*mib)
	grown.checkData(t, ctx, "before", sum)
}
