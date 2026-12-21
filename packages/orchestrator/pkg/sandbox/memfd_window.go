//go:build linux

package sandbox

import (
	"context"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd"
)

// resizeMemfdWindow moves the memory backend's window on the guest memfd to leave unusedTail
// bytes out. A backend that follows the guest's size both ways (uffd.MemfdResizer) is told the
// size; any other handler only grows, the restore's extend.
func resizeMemfdWindow(ctx context.Context, h uffd.Handler, unusedTail int64) error {
	if r, ok := h.(uffd.MemfdResizer); ok {
		return r.ResizeMemfd(ctx, unusedTail)
	}

	return h.ExtendMemfd(unusedTail)
}

// sealMemfdAfterRestore fixes the guest memfd's mapping once the restore has applied the hotplug
// size. A handler that cannot follow a later resize seals its window through SealMemfd; a
// uffd.MemfdResizer keeps its window open to the guest's size changes, and only the orchestrator's
// own copy of the memfd, which nothing resizes, is sealed, so a mapping readers hold through Slice
// is never replaced.
func sealMemfdAfterRestore(ctx context.Context, h uffd.Handler) {
	if _, ok := h.(uffd.MemfdResizer); !ok {
		h.SealMemfd()

		return
	}
	if memfd := h.PeekMemfd(ctx); memfd != nil {
		memfd.Seal()
	}
}

// memfdUnusedTailForKept is the unused tail of a guest memfd of fileBytes whose guest keeps
// keptMB of hotplug memory on top of ramMB of boot RAM: what a shrink's resize leaves out.
func memfdUnusedTailForKept(fileBytes, ramMB, keptMB, slotMB int64) int64 {
	return max(0, fileBytes-(ramMB+fc.MemoryHotplugUsableMB(keptMB, slotMB))<<20)
}
