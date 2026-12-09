package nodemanager

import (
	"time"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	orchestratorinfo "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
)

type DiskMetrics struct {
	MountPoint     string
	Device         string
	FilesystemType string
	UsedBytes      uint64
	TotalBytes     uint64
}
type Metrics struct {
	// Host metrics
	CpuAllocated         uint32
	CpuPercent           uint32
	CpuCount             uint32
	MemoryAllocatedBytes uint64
	MemoryUsedBytes      uint64
	MemoryTotalBytes     uint64
	SandboxCount         uint32
	MaxSandboxes         int64
	OutstandingWork      uint64

	// Hugepage pool metrics (page counts)
	RecentHugePageRefusal bool
	HugePagesTotal        uint64
	HugePagesUsed         uint64
	HugePagesReserved     uint64
	HugePageSizeBytes     uint64
	HugePagesCapacity     uint64 // pool ceiling, base pool plus overcommit allowance; 0 when not reported
	HugePagesBase         uint64 // base pool, the pages allocated at boot
	HugePagesBaseSet      bool   // the orchestrator reported HugePagesBase; 0 then is a pool that is all overcommit

	// Detailed disk metrics
	HostDisks []DiskMetrics
}

func (n *Node) UpdateMetricsFromServiceInfoResponse(info *orchestratorinfo.ServiceInfoResponse) {
	n.metricsMu.Lock()
	defer n.metricsMu.Unlock()

	n.updateMetrics(info)
}

// RecordHugePageRefusal tells placement to penalize the node until a fresh scrape.
func (n *Node) RecordHugePageRefusal() {
	n.metricsMu.Lock()
	defer n.metricsMu.Unlock()
	n.lastHugePageRefusal = time.Now()
}

// UpdateMetricsFromSync applies a sample requested at requestedAt. A
// placement recorded after that may be missing from the sample, so the view
// keeps its allocated CPU and memory, and the counts that placement added
// (hugepages, or used memory for ordinary pages), until the next sync.
// Allocated CPU and allocated and used memory keep the higher of the view and
// the sample: the sample also carries what other sandboxes did meanwhile.
func (n *Node) UpdateMetricsFromSync(info *orchestratorinfo.ServiceInfoResponse, requestedAt time.Time) {
	n.metricsMu.Lock()
	defer n.metricsMu.Unlock()

	if requestedAt.After(n.lastHugePageRefusal) {
		n.lastHugePageRefusal = time.Time{}
	}

	used, reserved := n.metrics.HugePagesUsed, n.metrics.HugePagesReserved
	allocated, memoryUsed := n.metrics.MemoryAllocatedBytes, n.metrics.MemoryUsedBytes
	cpuAllocated := n.metrics.CpuAllocated
	n.updateMetrics(info)
	hugePageAdded, ordinaryPageAdded := n.lastHugePageAdd.After(requestedAt), n.lastOrdinaryPageAdd.After(requestedAt)
	if hugePageAdded {
		n.metrics.HugePagesUsed, n.metrics.HugePagesReserved = used, reserved
	}
	if ordinaryPageAdded {
		n.metrics.MemoryUsedBytes = max(n.metrics.MemoryUsedBytes, memoryUsed)
	}
	if hugePageAdded || ordinaryPageAdded {
		n.metrics.MemoryAllocatedBytes = max(n.metrics.MemoryAllocatedBytes, allocated)
		n.metrics.CpuAllocated = max(n.metrics.CpuAllocated, cpuAllocated)
	}
}

func (n *Node) updateMetrics(info *orchestratorinfo.ServiceInfoResponse) {
	n.metrics = metricsFromServiceInfo(info)
}

func metricsFromServiceInfo(info *orchestratorinfo.ServiceInfoResponse) Metrics {
	disks := info.GetMetricDisks()
	hostDisks := make([]DiskMetrics, len(disks))
	for i, disk := range disks {
		hostDisks[i] = DiskMetrics{
			MountPoint:     disk.GetMountPoint(),
			Device:         disk.GetDevice(),
			FilesystemType: disk.GetFilesystemType(),
			UsedBytes:      disk.GetUsedBytes(),
			TotalBytes:     disk.GetTotalBytes(),
		}
	}

	return Metrics{
		CpuPercent:           info.GetMetricCpuPercent(),
		MemoryUsedBytes:      info.GetMetricMemoryUsedBytes(),
		CpuCount:             info.GetMetricCpuCount(),
		MemoryTotalBytes:     info.GetMetricMemoryTotalBytes(),
		CpuAllocated:         info.GetMetricCpuAllocated(),
		MemoryAllocatedBytes: info.GetMetricMemoryAllocatedBytes(),
		SandboxCount:         info.GetMetricSandboxesRunning(),
		MaxSandboxes:         info.GetMaxSandboxes(),
		OutstandingWork:      info.GetOutstandingWork(),

		HugePagesTotal:    info.GetMetricHugepagesTotal(),
		HugePagesUsed:     info.GetMetricHugepagesUsed(),
		HugePagesReserved: info.GetMetricHugepagesReserved(),
		HugePageSizeBytes: info.GetMetricHugepageSizeBytes(),
		HugePagesCapacity: info.GetMetricHugepagesCapacity(),
		HugePagesBase:     info.GetMetricHugepagesBase(),
		HugePagesBaseSet:  info.MetricHugepagesBase != nil,

		HostDisks: hostDisks,
	}
}

func (n *Node) Metrics() Metrics {
	n.metricsMu.RLock()
	defer n.metricsMu.RUnlock()

	result := Metrics{
		RecentHugePageRefusal: !n.lastHugePageRefusal.IsZero(),
		CpuAllocated:          n.metrics.CpuAllocated,
		CpuPercent:            n.metrics.CpuPercent,
		CpuCount:              n.metrics.CpuCount,
		MemoryAllocatedBytes:  n.metrics.MemoryAllocatedBytes,
		MemoryUsedBytes:       n.metrics.MemoryUsedBytes,
		MemoryTotalBytes:      n.metrics.MemoryTotalBytes,
		SandboxCount:          n.metrics.SandboxCount,
		MaxSandboxes:          n.metrics.MaxSandboxes,
		OutstandingWork:       n.metrics.OutstandingWork,

		HugePagesTotal:    n.metrics.HugePagesTotal,
		HugePagesUsed:     n.metrics.HugePagesUsed,
		HugePagesReserved: n.metrics.HugePagesReserved,
		HugePageSizeBytes: n.metrics.HugePageSizeBytes,
		HugePagesCapacity: n.metrics.HugePagesCapacity,
		HugePagesBase:     n.metrics.HugePagesBase,
		HugePagesBaseSet:  n.metrics.HugePagesBaseSet,

		HostDisks: make([]DiskMetrics, len(n.metrics.HostDisks)),
	}

	copy(result.HostDisks, n.metrics.HostDisks)

	return result
}

func apiMetrics(metrics Metrics) api.NodeMetrics {
	diskMetrics := make([]api.DiskMetrics, len(metrics.HostDisks))
	for i, disk := range metrics.HostDisks {
		diskMetrics[i] = api.DiskMetrics{
			Device:         disk.Device,
			FilesystemType: disk.FilesystemType,
			MountPoint:     disk.MountPoint,
			TotalBytes:     disk.TotalBytes,
			UsedBytes:      disk.UsedBytes,
		}
	}

	return api.NodeMetrics{
		AllocatedMemoryBytes: metrics.MemoryAllocatedBytes,
		MemoryUsedBytes:      metrics.MemoryUsedBytes,
		MemoryTotalBytes:     metrics.MemoryTotalBytes,
		AllocatedCPU:         metrics.CpuAllocated,
		CpuPercent:           metrics.CpuPercent,
		CpuCount:             metrics.CpuCount,
		HugePagesTotal:       metrics.HugePagesTotal,
		HugePagesUsed:        metrics.HugePagesUsed,
		HugePagesReserved:    metrics.HugePagesReserved,
		HugePageSizeBytes:    metrics.HugePageSizeBytes,
		Disks:                diskMetrics,
	}
}
