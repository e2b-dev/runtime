//go:build linux

package main

import (
	"testing"

	"github.com/stretchr/testify/require"
)

type lossyFile struct {
	data     []byte
	requests int
	lose     int
	moveTo   int64
}

func (f *lossyFile) WriteAt(p []byte, off int64) (int, error) {
	f.requests++
	if f.requests-1 == f.lose {
		if f.moveTo < 0 {
			return len(p), nil
		}
		off = f.moveTo
	}

	return copy(f.data[off:], p), nil
}

func (f *lossyFile) ReadAt(p []byte, off int64) (int, error) { return copy(p, f.data[off:]), nil }

func TestALostWriteIsFound(t *testing.T) {
	t.Parallel()
	const perPass = fileSize / ioSize
	run := func(lose int, moveTo int64) error {
		f := &lossyFile{data: make([]byte, fileSize), lose: lose, moveTo: moveTo}
		_, _, err := work(f, make([]byte, 2*ioSize), 3, func(i int) bool { return i < 3*perPass })

		return err
	}
	require.NoError(t, run(-1, -1))
	for _, lose := range []int{1, perPass, perPass + 1, 2*perPass + 7} {
		require.ErrorContains(t, run(lose, -1), "read back", "request %d dropped", lose)
	}
	require.ErrorContains(t, run(perPass+1, 0), "read back", "written elsewhere")
}
