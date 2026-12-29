package orchestrator

import (
	"slices"

	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
)

// diskResizeSizesMB are the open resizes of sbx as the build of its snapshot keeps
// them. A sandbox started from that build carries them on.
func diskResizeSizesMB(sbx sandbox.Sandbox) []int64 {
	var sizesMB []int64
	for _, resize := range sbx.DiskResizes {
		sizesMB = append(sizesMB, resize.SizeMB)
	}

	return sizesMB
}

// openDiskResizes puts the sizes a build kept back on a record. No request waits
// for their outcome any more.
func openDiskResizes(sizesMB []int64) []sandbox.DiskResize {
	var resizes []sandbox.DiskResize
	for _, sizeMB := range sizesMB {
		if resize := (sandbox.DiskResize{SizeMB: sizeMB}); !slices.Contains(resizes, resize) {
			resizes = append(resizes, resize)
		}
	}

	return resizes
}

// diskContentMB is what a build's disk holds besides the free space it was
// built with. A build that does not record that space counts as all content.
func diskContentMB(totalMB, freeMB int64) int64 {
	if freeMB <= 0 || freeMB >= totalMB {
		return totalMB
	}

	return totalMB - freeMB
}

func snapshotFreeDiskSizeMB(sbx sandbox.Sandbox) int64 {
	if sbx.DiskContentMB <= 0 {
		return 0
	}

	return max(sbx.TotalDiskSizeMB-sbx.DiskContentMB, 0)
}
