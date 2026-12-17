//go:build linux

package sandbox

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/clickhouse/pkg/hoststats"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/cgroup"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
)

// CgroupStatsFunc is a function that returns current cgroup resource usage statistics.
type CgroupStatsFunc func(ctx context.Context) (*cgroup.Stats, error)

// NetBytesFunc returns the bytes the guest's network device has received and
// sent since the Firecracker process started.
type NetBytesFunc func() (rx, tx uint64)

const hostStatsSamplingInterval = 1 * time.Second

type HostStatsCollector struct {
	metadata    HostStatsMetadata
	delivery    hoststats.Delivery
	cgroupStats CgroupStatsFunc
	memoryUsage func() (block.MemoryUsage, bool)
	netBytes    NetBytesFunc
	// memoryAnomalies is the tracker's anomaly count already logged.
	memoryAnomalies uint64

	prev hoststats.SandboxHostStat // previous sample; seeded with zero counters at construction

	stopCh    chan struct{}
	stoppedCh chan struct{}
	stopOnce  sync.Once
}

type HostStatsMetadata struct {
	SandboxID   string
	ExecutionID string
	TemplateID  string
	BuildID     string
	TeamID      uuid.UUID
	VCPUCount   int64
	MemoryMB    int64
	// CurrentMemoryMB, when set, is read for every row instead of MemoryMB: a shrink at resume
	// lowers the size after the collector is built.
	CurrentMemoryMB func() int64
	SandboxType     sandboxtypes.SandboxType
	Workload        sandboxtypes.Workload
}

func (m HostStatsMetadata) memoryMB() int64 {
	if m.CurrentMemoryMB != nil {
		return m.CurrentMemoryMB()
	}

	return m.MemoryMB
}

func NewHostStatsCollector(
	metadata HostStatsMetadata,
	delivery hoststats.Delivery,
	cgroupStats CgroupStatsFunc,
	memoryUsage func() (block.MemoryUsage, bool),
	netBytes NetBytesFunc,
) *HostStatsCollector {
	return &HostStatsCollector{
		metadata:    metadata,
		delivery:    delivery,
		cgroupStats: cgroupStats,
		memoryUsage: memoryUsage,
		netBytes:    netBytes,
		// Zero baseline so the first sample produces real deltas and interval.
		prev: hoststats.SandboxHostStat{
			Timestamp: time.Now(),
		},
		stopCh:    make(chan struct{}),
		stoppedCh: make(chan struct{}),
	}
}

// saturatingSub returns a - b, or 0 if b > a.
// This prevents uint64 underflow wrapping when cgroup counters reset
// (e.g. after sandbox resume from snapshot or cgroup migration).
func saturatingSub(a, b uint64) uint64 {
	if a < b {
		return 0
	}

	return a - b
}

// CollectSample collects a single cgroup statistics sample for the sandbox,
// computes deltas from the previous sample, and delivers the row.
func (h *HostStatsCollector) CollectSample(ctx context.Context) error {
	stat, ok, err := h.sampleCgroup(ctx)
	if err != nil || !ok {
		return err
	}

	return h.pushWithMemory(ctx, stat)
}

// sampleCgroup reads the cgroup and network counters and fixes the sample's time and interval.
// It returns false when the cgroup reports no statistics.
func (h *HostStatsCollector) sampleCgroup(ctx context.Context) (hoststats.SandboxHostStat, bool, error) {
	cgroupStats, err := h.cgroupStats(ctx)
	if err != nil {
		return hoststats.SandboxHostStat{}, false, fmt.Errorf("failed to get cgroup stats: %w", err)
	}

	if cgroupStats == nil {
		return hoststats.SandboxHostStat{}, false, nil
	}

	netRx, netTx := h.netBytes()
	now := time.Now()

	return hoststats.SandboxHostStat{
		Timestamp:                now,
		SandboxID:                h.metadata.SandboxID,
		SandboxExecutionID:       h.metadata.ExecutionID,
		SandboxTemplateID:        h.metadata.TemplateID,
		SandboxBuildID:           h.metadata.BuildID,
		SandboxTeamID:            h.metadata.TeamID,
		SandboxVCPUCount:         h.metadata.VCPUCount,
		SandboxMemoryMB:          h.metadata.memoryMB(),
		CgroupCPUUsageUsec:       cgroupStats.CPUUsageUsec,
		CgroupCPUUserUsec:        cgroupStats.CPUUserUsec,
		CgroupCPUSystemUsec:      cgroupStats.CPUSystemUsec,
		CgroupMemoryUsage:        cgroupStats.MemoryUsageBytes,
		CgroupMemoryPeak:         cgroupStats.MemoryPeakBytes,
		DeltaCgroupCPUUsageUsec:  saturatingSub(cgroupStats.CPUUsageUsec, h.prev.CgroupCPUUsageUsec),
		DeltaCgroupCPUUserUsec:   saturatingSub(cgroupStats.CPUUserUsec, h.prev.CgroupCPUUserUsec),
		DeltaCgroupCPUSystemUsec: saturatingSub(cgroupStats.CPUSystemUsec, h.prev.CgroupCPUSystemUsec),
		IntervalUs:               uint64(now.Sub(h.prev.Timestamp).Microseconds()),
		NetRxBytes:               netRx,
		NetTxBytes:               netTx,
		DeltaNetRxBytes:          saturatingSub(netRx, h.prev.NetRxBytes),
		DeltaNetTxBytes:          saturatingSub(netTx, h.prev.NetTxBytes),
		SandboxType:              h.metadata.SandboxType.String(),
		WorkloadType:             h.metadata.Workload.Type,
		WorkloadID:               h.metadata.Workload.ID,
		WorkloadRevision:         h.metadata.Workload.Revision,
	}, true, nil
}

// pushWithMemory adds the guest memory fields to a cgroup sample and delivers the row.
func (h *HostStatsCollector) pushWithMemory(ctx context.Context, stat hoststats.SandboxHostStat) error {
	memory, measured := h.memoryUsage()
	stat.GuestMemoryMeasured = measured
	if measured {
		stat.GuestMemoryHeldBytes = memory.HeldBytes()
		stat.GuestMemoryHeldMiBMillis = memory.HeldMiBMillis
		stat.DeltaGuestMemoryHeldMiBMillis = saturatingSub(memory.HeldMiBMillis, h.prev.GuestMemoryHeldMiBMillis)
		// The anomaly counter has no sandbox; this line names it.
		if memory.Anomalies > h.memoryAnomalies {
			logger.L().Warn(ctx, "held-memory accounting anomaly",
				logger.WithSandboxID(h.metadata.SandboxID),
				logger.WithExecutionID(h.metadata.ExecutionID),
				zap.Uint64("anomalies", memory.Anomalies))
			h.memoryAnomalies = memory.Anomalies
		}
	}

	if err := h.delivery.Push(stat); err != nil {
		return fmt.Errorf("failed to push stat to delivery: %w", err)
	}

	h.prev = stat

	return nil
}

// StartAfter begins collection once ready closes, or at once when ready is nil. The export bills
// the largest size any row of an execution names, so no row may precede a resume's shrink.
func (h *HostStatsCollector) StartAfter(ctx context.Context, ready <-chan struct{}) {
	if ready != nil {
		select {
		case <-ready:
		case <-h.stopCh:
		case <-ctx.Done():
		}
	}
	h.Start(ctx)
}

// Start begins periodic collection of host statistics.
func (h *HostStatsCollector) Start(ctx context.Context) {
	defer close(h.stoppedCh)

	// Push the zero baseline as the first row. The first real CollectSample
	// on the ticker tick will diff against prev (zero counters at prev.Timestamp),
	// capturing all values accumulated since then without missing anything.
	initial := hoststats.SandboxHostStat{
		Timestamp:          h.prev.Timestamp,
		SandboxID:          h.metadata.SandboxID,
		SandboxExecutionID: h.metadata.ExecutionID,
		SandboxTemplateID:  h.metadata.TemplateID,
		SandboxBuildID:     h.metadata.BuildID,
		SandboxTeamID:      h.metadata.TeamID,
		SandboxVCPUCount:   h.metadata.VCPUCount,
		SandboxMemoryMB:    h.metadata.memoryMB(),
		SandboxType:        h.metadata.SandboxType.String(),
		WorkloadType:       h.metadata.Workload.Type,
		WorkloadID:         h.metadata.Workload.ID,
		WorkloadRevision:   h.metadata.Workload.Revision,
	}
	if err := h.delivery.Push(initial); err != nil {
		logger.L().Error(ctx, "failed to push initial host stats baseline",
			logger.WithSandboxID(h.metadata.SandboxID),
			logger.WithTeamID(h.metadata.TeamID.String()),
			zap.Error(err))
	}

	ticker := time.NewTicker(hostStatsSamplingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := h.CollectSample(ctx); err != nil {
				// Log error but continue sampling - don't kill the sandbox
				logger.L().Error(ctx, "failed to collect host stats sample",
					logger.WithSandboxID(h.metadata.SandboxID),
					logger.WithTeamID(h.metadata.TeamID.String()),
					zap.Error(err))
			}
		case <-h.stopCh:
			return
		case <-ctx.Done():
			return
		}
	}
}

// Stop halts periodic collection and takes a final sample
func (h *HostStatsCollector) Stop(ctx context.Context) {
	h.StopAfter(ctx, func() {})
}

// StopAfter halts periodic collection and reads the cgroup counters at once, then
// delivers the final sample after settle returns. Waiting for the memory total
// adds no samples and does not lengthen the final sample's interval.
func (h *HostStatsCollector) StopAfter(ctx context.Context, settle func()) {
	h.stopOnce.Do(func() {
		close(h.stopCh)
		<-h.stoppedCh

		// Take final sample before process terminates
		stat, ok, err := h.sampleCgroup(ctx)
		settle()
		if err == nil && ok {
			err = h.pushWithMemory(ctx, stat)
		}
		if err != nil {
			// Log but don't fail the shutdown
			logger.L().Error(ctx, "failed to collect final host stats sample",
				logger.WithSandboxID(h.metadata.SandboxID),
				logger.WithTeamID(h.metadata.TeamID.String()),
				zap.Error(err))
		}
	})
}
