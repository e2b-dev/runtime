//go:build linux

package server

import (
	"regexp"

	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
)

// buildOfCacheName returns the build that a name in the template cache folder
// or in the data-file folder belongs to: in both a name is the build ID, a
// hyphen and more. The ID is spelled as whoever took the build gave it, in
// capitals for one, so two names of one build can differ: compare the
// returned IDs, never the names. What follows the hyphen is not read: a
// build's file of a kind added later is still the build's.
func buildOfCacheName(name string) (uuid.UUID, bool) {
	// The lengths of the spellings uuid.Parse reads: with hyphens, without, in
	// braces, as a URN.
	for _, idLen := range []int{36, 32, 38, 45} {
		if len(name) <= idLen || name[idLen] != '-' {
			continue
		}
		if id, err := uuid.Parse(name[:idLen]); err == nil {
			return id, true
		}
	}

	return uuid.Nil, false
}

// runFileName is the whole name of a run file: its kind, the ID of the sandbox
// or of the throwaway of its prefetch harvest, the random part that
// storage.SandboxFiles adds, and its ending.
func runFileName(kind, ending string) *regexp.Regexp {
	return regexp.MustCompile(`^` + kind + `-(?:` + harvestSandboxIDPrefix + `)?([a-z0-9]+)-[a-z0-9]{20}` + ending + `$`)
}

// runFileNames are the names that storage.SandboxFiles gives the files of a
// run. An overlay that rootfs.OverlayDisk swapped in for a seal carries the
// seal's number, and block.Cache puts a bitmap beside an overlay. What a data
// plane keeps under a name it derives from one of these paths
// (sandbox.SandboxDataPlaneRequest) is not among them.
var runFileNames = []*regexp.Regexp{
	runFileName(`rootfs`, `(?:-seal[1-9][0-9]*)?\.cow(?:`+regexp.QuoteMeta(block.PresenceFileSuffix)+`)?`),
	runFileName(`rootfs`, `\.link`),
	runFileName(`(?:fc|uffd)`, `\.sock`),
	runFileName(`fc-metrics`, `\.fifo`),
}

// sandboxOfRunFile returns the sandbox that a run file's name belongs to. The
// files of a prefetch harvest belong to the sandbox it harvests.
func sandboxOfRunFile(name string) (string, bool) {
	for _, shape := range runFileNames {
		if match := shape.FindStringSubmatch(name); match != nil {
			return match[1], true
		}
	}

	return "", false
}
