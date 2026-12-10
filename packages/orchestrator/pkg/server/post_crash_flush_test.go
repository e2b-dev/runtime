package server

import (
	"errors"
	"fmt"
	"io/fs"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
)

// wrapLikeCleanup reproduces how a flush error reaches the cleanup call site:
// path flush -> NBDProvider.Close -> cleanup.Run errors.Join -> Sandbox.Close.
func wrapLikeCleanup(inner ...error) error {
	steps := make([]error, 0, len(inner))
	for _, err := range inner {
		flush := fmt.Errorf("sync NBD device: %w", &fs.PathError{Op: "fsync", Path: "/dev/nbd0", Err: err})
		steps = append(steps, fmt.Errorf("error flushing cow device: %w", flush))
	}

	return fmt.Errorf("failed to cleanup sandbox: %w", errors.Join(steps...))
}

func TestIsExpectedPostCrashFlushError(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		err  error
		want bool
	}{
		"EIO deep-wrapped":             {wrapLikeCleanup(syscall.EIO), true},
		"ENXIO deep-wrapped":           {wrapLikeCleanup(syscall.ENXIO), true},
		"EIO and ENXIO joined":         {wrapLikeCleanup(syscall.EIO, syscall.ENXIO), true},
		"EIO bare":                     {syscall.EIO, true},
		"EIO joined with a real error": {wrapLikeCleanup(syscall.EIO, errors.New("failed to remove cgroup")), false},
		"disk full (ENOSPC)":           {wrapLikeCleanup(syscall.ENOSPC), false},
		"generic error":                {wrapLikeCleanup(errors.New("boom")), false},
		"nil":                          {nil, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, isExpectedPostCrashFlushError(tc.err))
		})
	}
}
