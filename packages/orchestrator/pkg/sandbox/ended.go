//go:build linux

package sandbox

import (
	"time"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
)

// EndedLifetime is how long an ended sandbox stays listed. The node cannot
// tell which API replica listed it, or whether the response arrived, so it
// is listed on every sync in that time; the API's kill is idempotent.
const EndedLifetime = 2 * time.Minute

// FinalDiskLifetime is how long the final size of a disk is told after its
// sandbox closed. A caller that lost a resize's answer asks for it, and may do
// so after the sandbox left the list of ended ones.
const FinalDiskLifetime = 2 * EndedLifetime

// finalDisk is the size a disk had when its sandbox ended. It exists from the
// moment the sandbox leaves the live map, however it ends, and belongs to one
// lifecycle: a checkpoint or a reboot starts the next one under the same
// execution ID.
type finalDisk struct {
	lifecycleID string
	// sizeMB is 0 until it is known: a grow may still change it.
	sizeMB int64
	// expiresAt is zero until the sandbox has closed.
	expiresAt time.Time
}

// EndedSandbox is what the node still reports about a sandbox that ended
// without being asked to, after its resources were released.
type EndedSandbox struct {
	SandboxID   string
	TeamID      string
	ExecutionID string
	Vcpu        int64
	RamMB       int64
	MemoryMB    int64
	// DiskSizeMB is Sandbox.DiskSizeMB, 0 when it is not known.
	DiskSizeMB int64
	StartedAt  time.Time
	GuestEvent fc.GuestEvent

	lifecycleID string
	expiresAt   time.Time
}

// AddEnded records that sbx ended without being asked to, so the API learns
// of it at its next sync. A later end of the same sandbox ID replaces it.
func (m *Map) AddEnded(sbx *Sandbox, event fc.GuestEvent, now time.Time) {
	m.registryMu.Lock()
	defer m.registryMu.Unlock()
	// Under the lock, so that a grow which ends now finds the record.
	diskSizeMB, settled := sbx.DiskSizeMB()
	if !settled {
		diskSizeMB = 0
	}

	m.ended[sbx.Runtime.SandboxID] = EndedSandbox{
		SandboxID:   sbx.Runtime.SandboxID,
		TeamID:      sbx.Runtime.TeamID,
		ExecutionID: sbx.Runtime.ExecutionID,
		Vcpu:        sbx.Config.Vcpu,
		RamMB:       sbx.Config.RamMB,
		MemoryMB:    sbx.MemoryMB(),
		DiskSizeMB:  diskSizeMB,
		StartedAt:   sbx.GetStartedAt(),
		GuestEvent:  event,
		lifecycleID: sbx.LifecycleID,
		expiresAt:   now.Add(EndedLifetime),
	}
}

// settleEndedDisk puts the size of sbx's disk into its records, if it ended
// while a grow of the disk had not returned. A reboot in place keeps the
// execution, so only the lifecycle tells whose record it is.
func (m *Map) settleEndedDisk(sbx *Sandbox) {
	m.registryMu.Lock()
	defer m.registryMu.Unlock()
	m.settleFinalDiskLocked(sbx)
	e, ok := m.ended[sbx.Runtime.SandboxID]
	if !ok || e.lifecycleID != sbx.LifecycleID {
		return
	}
	if size, settled := sbx.DiskSizeMB(); settled {
		e.DiskSizeMB = size
		m.ended[sbx.Runtime.SandboxID] = e
	}
}

// settleFinalDiskLocked puts the size of sbx's disk into its final record, once
// no grow can change it. It returns nil when the record is another lifecycle's.
func (m *Map) settleFinalDiskLocked(sbx *Sandbox) *finalDisk {
	d := m.finalDisks[sbx.Runtime.ExecutionID]
	if d == nil || d.lifecycleID != sbx.LifecycleID {
		return nil
	}
	if size, settled := sbx.DiskSizeMB(); settled {
		d.sizeMB = size
	}

	return d
}

// closeFinalDisk starts the lifetime of sbx's final record and forgets those
// whose time is over.
func (m *Map) closeFinalDisk(sbx *Sandbox, now time.Time) {
	m.registryMu.Lock()
	defer m.registryMu.Unlock()
	if d := m.settleFinalDiskLocked(sbx); d != nil && d.expiresAt.IsZero() {
		d.expiresAt = now.Add(FinalDiskLifetime)
	}
	for id, d := range m.finalDisks {
		if d.expired(now) {
			delete(m.finalDisks, id)
		}
	}
}

func (d *finalDisk) expired(now time.Time) bool {
	return !d.expiresAt.IsZero() && !now.Before(d.expiresAt)
}

// DiskOfExecution finds the disk of one execution of a sandbox: the live
// sandbox, or the final size of one that ended, 0 when that is not known yet.
// found is false when the node does not know the execution, or not any more.
// Both are looked up in one step, so a lifecycle is never answered for with the
// record of the one before it.
func (m *Map) DiskOfExecution(sandboxID, executionID string, now time.Time) (live *Sandbox, finalMB int64, found bool) {
	m.registryMu.Lock()
	defer m.registryMu.Unlock()
	if sbx, ok := m.live.Get(sandboxID); ok && sbx.Runtime.ExecutionID == executionID {
		return sbx, 0, true
	}
	d := m.finalDisks[executionID]
	if d == nil || d.expired(now) {
		return nil, 0, false
	}

	return nil, d.sizeMB, true
}

// EndedItems returns the ended sandboxes still within their lifetime and
// forgets the rest.
func (m *Map) EndedItems(now time.Time) []EndedSandbox {
	m.registryMu.Lock()
	defer m.registryMu.Unlock()

	items := make([]EndedSandbox, 0, len(m.ended))
	for id, e := range m.ended {
		if !now.Before(e.expiresAt) {
			delete(m.ended, id)

			continue
		}
		items = append(items, e)
	}

	return items
}

// DropEnded forgets an ended sandbox, and reports whether there was one.
func (m *Map) DropEnded(sandboxID string) bool {
	m.registryMu.Lock()
	defer m.registryMu.Unlock()

	_, ok := m.ended[sandboxID]
	delete(m.ended, sandboxID)

	return ok
}
