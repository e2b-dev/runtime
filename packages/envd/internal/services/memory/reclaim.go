package memory

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// CgroupUsage is the memory.current of the cgroups at paths together, in bytes.
func CgroupUsage(paths []string) (uint64, error) {
	var total uint64
	for _, path := range paths {
		b, err := os.ReadFile(filepath.Join(path, "memory.current"))
		if err != nil {
			return 0, fmt.Errorf("read memory.current of %s: %w", path, err)
		}
		v, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("parse memory.current of %s: %w", path, err)
		}
		total += v
	}

	return total, nil
}

// PageCache is the page cache of the user and PTY cgroups together, in bytes.
type PageCache struct {
	// Clean is their active and inactive file pages less those dirty or under writeback. The kernel
	// drops clean file pages without writing anything, and a virtio-mem unplug drops them itself in
	// the ranges it takes, active or not. Unlike memory.stat's file, the file lists leave out tmpfs
	// and shared memory, which sit on the anonymous lists and cannot be dropped.
	Clean uint64
	// Mapped is their page cache mapped into a process (file_mapped): program text, libraries and
	// mmapped files, which fault back in on every touch once dropped. It includes mapped shared
	// memory, so it is an upper bound on the mapped part of Clean.
	Mapped uint64
}

// CgroupPageCache reads the page cache of the cgroups at paths from their memory.stat.
func CgroupPageCache(paths []string) (PageCache, error) {
	var total PageCache
	for _, path := range paths {
		stat, err := Meminfo(filepath.Join(path, "memory.stat"))
		if err != nil {
			return PageCache{}, fmt.Errorf("read memory.stat of %s: %w", path, err)
		}
		var file, unclean, mapped uint64
		for key, sum := range map[string]*uint64{"active_file": &file, "inactive_file": &file, "file_dirty": &unclean, "file_writeback": &unclean, "file_mapped": &mapped} {
			v, ok := stat[key]
			if !ok {
				return PageCache{}, fmt.Errorf("memory.stat of %s has no %s", path, key)
			}
			*sum += v
		}
		total.Clean += file - min(unclean, file)
		total.Mapped += mapped
	}

	return total, nil
}

// ReclaimCgroup asks the kernel to reclaim bytes from the cgroup at path and below it. The kernel
// answers EAGAIN when it reclaimed less, which without swap is the anonymous memory it cannot drop.
func ReclaimCgroup(path string, bytes int64) error {
	f, err := os.OpenFile(filepath.Join(path, "memory.reclaim"), os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.WriteString(strconv.FormatInt(bytes, 10)); err != nil {
		return err
	}

	return nil
}

// Meminfo reads the fields of a meminfo file, in bytes.
func Meminfo(path string) (map[string]uint64, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	out := map[string]uint64{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 2 {
			continue
		}
		v, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			continue
		}
		if len(fields) > 2 && fields[2] == "kB" {
			v <<= 10
		}
		out[strings.TrimSuffix(fields[0], ":")] = v
	}

	return out, sc.Err()
}

// ReclaimTarget is how much page cache to reclaim so that want bytes are free: none of what is free
// already, and no more than the inactive file pages, which the kernel drops cheaply. Active page
// cache and anonymous memory without swap make memory.reclaim scan for up to a second for little,
// so a target under minReclaim is not worth asking for. A guest with swap reclaims nothing: there
// memory.reclaim would also swap out the processes' anonymous memory, and the guest kernel predates
// the swappiness key that could stop it.
func ReclaimTarget(want int64, meminfo map[string]uint64) int64 {
	free := meminfo["MemFree"]
	if want <= 0 || uint64(want) <= free || meminfo["SwapTotal"] > 0 {
		return 0
	}
	target := min(want-int64(free), int64(meminfo["Inactive(file)"]))
	if target < minReclaim {
		return 0
	}

	return target
}

// minReclaim is the smallest reclaim worth its scan.
const minReclaim = 64 << 20

// ReclaimBounded reclaims page cache from the cgroup at path, in chunks of at most chunk bytes, until
// want bytes are free. Before every chunk it reads meminfo again and asks only for what ReclaimTarget
// still allows, so once the inactive page cache is gone it stops instead of making the kernel scan
// for memory it cannot drop. It also stops at the first chunk the kernel cannot complete and once
// budget passed. It returns how much it asked for.
func ReclaimBounded(path string, want, chunk int64, budget time.Duration, readMeminfo func() (map[string]uint64, error)) (int64, error) {
	deadline := time.Now().Add(budget)
	var asked int64
	for time.Now().Before(deadline) {
		meminfo, err := readMeminfo()
		if err != nil {
			return asked, err
		}
		target := ReclaimTarget(want, meminfo)
		if target <= 0 {
			return asked, nil
		}
		n := min(chunk, target)
		if err := ReclaimCgroup(path, n); err != nil {
			return asked, err
		}
		asked += n
	}

	return asked, nil
}

// MappedOutsideUsed is the part of the cgroups' mapped page cache that WorkloadUsed does not count:
// all of it without swap, none of it with swap, where every page cache page stays counted.
func MappedOutsideUsed(mapped uint64, meminfo map[string]uint64) uint64 {
	if meminfo["SwapTotal"] > 0 {
		return 0
	}

	return mapped
}

// WorkloadUsed is the memory the guest's workload needs resident, in bytes, for a host deciding how
// far it may shrink the guest: the larger of what the user and PTY cgroups hold (cgroupCurrent, less
// their clean page cache, cgroupCleanFile) and what the whole guest has in use (MemTotal less
// MemAvailable), plus what is swapped out, which comes back into memory when it is touched. The
// guest-wide figure covers processes in cgroups envd does not manage, the ones a customer creates
// and the root cgroup included; MemAvailable already counts the page cache and slab the kernel can
// reclaim, so they are not counted as in use. Clean page cache is not counted even when active: the
// unplug drops it, and the worst a dropped file costs is a read from disk. Dirty page cache stays
// counted, since it has to be written back before it can go. A guest with swap keeps its page cache
// counted too: under the unplug's pressure its kernel may swap the processes out rather than drop it.
func WorkloadUsed(cgroupCurrent, cgroupCleanFile uint64, meminfo map[string]uint64) uint64 {
	guest := meminfo["MemTotal"] - min(meminfo["MemAvailable"], meminfo["MemTotal"])
	swapped := meminfo["SwapTotal"] - min(meminfo["SwapFree"], meminfo["SwapTotal"])
	cgroups := cgroupCurrent
	if meminfo["SwapTotal"] == 0 {
		cgroups -= min(cgroupCleanFile, cgroupCurrent)
	}

	return max(cgroups, guest) + swapped
}
