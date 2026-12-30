//go:build linux

package rootfs

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExt4Size(t *testing.T) {
	t.Parallel()
	disk := func(change func(sb []byte)) contextReaderAt {
		data := make([]byte, growBlockSize)
		sb := data[ext4SuperblockOffset:]
		binary.LittleEndian.PutUint32(sb[ext4BlocksLoOffset:], 256)
		binary.LittleEndian.PutUint32(sb[ext4LogBlockOffset:], 2)
		binary.LittleEndian.PutUint16(sb[ext4MagicOffset:], ext4Magic)
		binary.LittleEndian.PutUint32(sb[ext4BlocksHiOffset:], 1)
		change(sb)

		return memoryDisk(data)
	}
	for _, tc := range []struct {
		name   string
		change func(sb []byte)
		want   int64
	}{
		{name: "32 bit", change: func([]byte) {}, want: 1 << 20},
		{name: "64 bit", change: func(sb []byte) {
			binary.LittleEndian.PutUint32(sb[ext4IncompatOffset:], ext4Incompat64Bit)
			binary.LittleEndian.PutUint32(sb[ext4LogBlockOffset:], 0)
		}, want: 1<<18 + 1<<42},
		{name: "no filesystem", change: func(sb []byte) { clear(sb) }},
		{name: "a block size there is not", change: func(sb []byte) { binary.LittleEndian.PutUint32(sb[ext4LogBlockOffset:], 60) }},
		{name: "a size no disk has", change: func(sb []byte) {
			binary.LittleEndian.PutUint32(sb[ext4IncompatOffset:], ext4Incompat64Bit)
			binary.LittleEndian.PutUint32(sb[ext4BlocksHiOffset:], 1<<31)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			size, ok, err := Ext4Size(t.Context(), disk(tc.change))
			require.NoError(t, err)
			require.Equal(t, tc.want != 0, ok)
			require.Equal(t, tc.want, size)
		})
	}
}

type memoryDisk []byte

func (m memoryDisk) ReadAt(_ context.Context, p []byte, off int64) (int, error) {
	return copy(p, m[off:]), nil
}
