//go:build linux

package rootfs

import (
	"context"
	"encoding/binary"
	"fmt"

	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

const (
	ext4BlocksLoOffset   = 0x4
	ext4LogBlockOffset   = 0x18
	ext4BlocksHiOffset   = 0x150
	ext4Incompat64Bit    = 0x80
	ext4MaxLogBlockShift = 6
)

type contextReaderAt interface {
	ReadAt(ctx context.Context, p []byte, off int64) (int, error)
}

// Ext4Size reads the size of the ext4 filesystem on the disk from its primary
// superblock. ok is false if there is none. The tenant wrote the bytes, so the
// answer is a hint and not a bound.
func Ext4Size(ctx context.Context, disk contextReaderAt) (size int64, ok bool, err error) {
	block := make([]byte, header.RootfsBlockSize)
	n, err := disk.ReadAt(ctx, block, 0)
	if err != nil {
		return 0, false, fmt.Errorf("read the superblock: %w", err)
	}
	if n < ext4SuperblockOffset+ext4SuperblockSize {
		return 0, false, nil
	}
	sb := block[ext4SuperblockOffset : ext4SuperblockOffset+ext4SuperblockSize]
	shift := binary.LittleEndian.Uint32(sb[ext4LogBlockOffset:])
	if binary.LittleEndian.Uint16(sb[ext4MagicOffset:]) != ext4Magic || shift > ext4MaxLogBlockShift {
		return 0, false, nil
	}
	blocks := uint64(binary.LittleEndian.Uint32(sb[ext4BlocksLoOffset:]))
	if binary.LittleEndian.Uint32(sb[ext4IncompatOffset:])&ext4Incompat64Bit != 0 {
		blocks |= uint64(binary.LittleEndian.Uint32(sb[ext4BlocksHiOffset:])) << 32
	}
	if blocks > uint64(maxDiskSize)>>(10+shift) {
		return 0, false, nil
	}

	return int64(blocks << (10 + shift)), true, nil
}
