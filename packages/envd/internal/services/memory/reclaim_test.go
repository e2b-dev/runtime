package memory

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCgroupUsage(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		currents []string // one memory.current per cgroup; "" leaves the file out
		want     uint64
		wantErr  bool
	}{
		"the cgroups' usage adds up":         {currents: []string{"1048576\n", "4096\n"}, want: 1048576 + 4096},
		"a cgroup without memory.current":    {currents: []string{""}, wantErr: true},
		"a memory.current that is no number": {currents: []string{"max\n"}, wantErr: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			paths := make([]string, 0, len(tc.currents))
			for _, current := range tc.currents {
				dir := t.TempDir()
				if current != "" {
					require.NoError(t, os.WriteFile(filepath.Join(dir, "memory.current"), []byte(current), 0o644))
				}
				paths = append(paths, dir)
			}

			got, err := CgroupUsage(paths)
			if tc.wantErr {
				require.Error(t, err)

				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestCgroupPageCache(t *testing.T) {
	t.Parallel()

	const full = "active_file %d\ninactive_file %d\nfile_dirty %d\nfile_writeback %d\nfile_mapped %d\n"
	for name, tc := range map[string]struct {
		stats   []string // one memory.stat per cgroup; "" leaves the file out
		want    PageCache
		wantErr bool
	}{
		"active and inactive page cache both count":   {stats: []string{"anon 4096\nfile 8192\nshmem 1024\n" + fmt.Sprintf(full, 3072, 2048, 0, 0, 0)}, want: PageCache{Clean: 3072 + 2048}},
		"the cgroups add up":                          {stats: []string{fmt.Sprintf(full, 1024, 0, 0, 0, 256), fmt.Sprintf(full, 0, 512, 0, 0, 128)}, want: PageCache{Clean: 1024 + 512, Mapped: 256 + 128}},
		"dirty and writeback pages are not clean":     {stats: []string{fmt.Sprintf(full, 3072, 2048, 1024, 512, 0)}, want: PageCache{Clean: 3072 + 2048 - 1024 - 512}},
		"more dirty than file pages counts nothing":   {stats: []string{fmt.Sprintf(full, 512, 0, 1024, 0, 0)}, want: PageCache{}},
		"mapped pages stay clean and are reported":    {stats: []string{fmt.Sprintf(full, 3072, 0, 0, 0, 2048)}, want: PageCache{Clean: 3072, Mapped: 2048}},
		"a cgroup without memory.stat":                {stats: []string{""}, wantErr: true},
		"a memory.stat without the dirty page counts": {stats: []string{"active_file 1024\ninactive_file 512\nfile_mapped 0\n"}, wantErr: true},
		"a memory.stat without file_mapped":           {stats: []string{"active_file 1024\ninactive_file 512\nfile_dirty 0\nfile_writeback 0\n"}, wantErr: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			paths := make([]string, 0, len(tc.stats))
			for _, stat := range tc.stats {
				dir := t.TempDir()
				if stat != "" {
					require.NoError(t, os.WriteFile(filepath.Join(dir, "memory.stat"), []byte(stat), 0o644))
				}
				paths = append(paths, dir)
			}

			got, err := CgroupPageCache(paths)
			if tc.wantErr {
				require.Error(t, err)

				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestReclaimCgroupWritesBytes(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		hasReclaim bool
		wantErr    bool
	}{
		"the byte count is written":       {hasReclaim: true},
		"a kernel without memory.reclaim": {hasReclaim: false, wantErr: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			if tc.hasReclaim {
				require.NoError(t, os.WriteFile(filepath.Join(dir, "memory.reclaim"), nil, 0o644))
			}

			err := ReclaimCgroup(dir, 268435456)
			if tc.wantErr {
				require.Error(t, err)

				return
			}
			require.NoError(t, err)
			b, err := os.ReadFile(filepath.Join(dir, "memory.reclaim"))
			require.NoError(t, err)
			assert.Equal(t, "268435456", string(b))
		})
	}
}

func TestMeminfo(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "meminfo")
	require.NoError(t, os.WriteFile(path, []byte("MemTotal:  4145152 kB\nMemFree:   1048576 kB\nHugePages_Total: 0\n"), 0o644))

	mi, err := Meminfo(path)
	require.NoError(t, err)
	assert.Equal(t, uint64(1<<30), mi["MemFree"], "kB fields are read in bytes")
	assert.Equal(t, uint64(0), mi["HugePages_Total"], "unitless fields are read as they are")
}

func TestReclaimTarget(t *testing.T) {
	t.Parallel()
	const mib = int64(1) << 20
	base := map[string]uint64{"MemFree": 1 << 30, "Active(file)": 256 << 20, "Inactive(file)": 256 << 20}
	withSwap := map[string]uint64{"MemFree": 1 << 30, "Inactive(file)": 1 << 30, "SwapTotal": 1 << 30}
	noSwap := map[string]uint64{"MemFree": 1 << 30, "Inactive(file)": 1 << 30}

	for name, tc := range map[string]struct {
		want    int64
		meminfo map[string]uint64
		target  int64
	}{
		"already free":                         {want: 512 * mib, meminfo: base, target: 0},
		"the part that is not free":            {want: 1024*mib + 128*mib, meminfo: base, target: 128 * mib},
		"no more than the inactive page cache": {want: 3072 * mib, meminfo: base, target: 256 * mib},
		"too little to be worth the scan":      {want: 1024*mib + 32*mib, meminfo: base, target: 0},
		"a guest with swap reclaims nothing":   {want: 2048 * mib, meminfo: withSwap, target: 0},
		"the same guest without swap":          {want: 2048 * mib, meminfo: noSwap, target: 1024 * mib},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.target, ReclaimTarget(tc.want, tc.meminfo))
		})
	}
}

// fakeGuest is a guest's meminfo as reclaim chunks change it: every byte asked for comes out of the
// inactive page cache, as long as there is some, and becomes free.
type fakeGuest struct {
	free, inactive uint64
	reads          int
}

func (g *fakeGuest) meminfo() (map[string]uint64, error) {
	g.reads++

	return map[string]uint64{"MemFree": g.free, "Inactive(file)": g.inactive}, nil
}

func (g *fakeGuest) reclaimDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "memory.reclaim"), nil, 0o644))

	return dir
}

func TestReclaimBoundedRereadsMeminfoBeforeEveryChunk(t *testing.T) {
	t.Parallel()
	const mib = int64(1) << 20
	g := &fakeGuest{free: 0, inactive: 200 << 20}
	dir := g.reclaimDir(t)
	read := func() (map[string]uint64, error) {
		mi, err := g.meminfo()
		// What the previous chunk asked for is free now.
		if b, rerr := os.ReadFile(filepath.Join(dir, "memory.reclaim")); rerr == nil && len(b) > 0 {
			var n int64
			_, _ = fmt.Sscan(string(b), &n)
			g.free += uint64(n)
			g.inactive -= min(g.inactive, uint64(n))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "memory.reclaim"), nil, 0o644))
			mi = map[string]uint64{"MemFree": g.free, "Inactive(file)": g.inactive}
		}

		return mi, err
	}

	// 1 GiB wanted, but only 200 MiB of inactive cache: 64, 64 and 64 MiB, then 8 MiB left is under
	// the minimum and the loop stops instead of asking for memory the kernel cannot drop.
	asked, err := ReclaimBounded(dir, 1024*mib, 64*mib, time.Second, read)
	require.NoError(t, err)
	assert.Equal(t, 192*mib, asked)
	assert.Equal(t, 4, g.reads, "meminfo is read before every chunk and once more to stop")
}

func TestReclaimBoundedStopsWhenEnoughIsFree(t *testing.T) {
	t.Parallel()
	g := &fakeGuest{free: 2 << 30, inactive: 1 << 30}
	asked, err := ReclaimBounded(g.reclaimDir(t), 1<<30, 64<<20, time.Second, g.meminfo)
	require.NoError(t, err)
	assert.Zero(t, asked)
}

func TestReclaimBoundedStopsOnAShortChunk(t *testing.T) {
	t.Parallel()
	g := &fakeGuest{inactive: 1 << 30}
	asked, err := ReclaimBounded(t.TempDir(), 200<<20, 64<<20, time.Second, g.meminfo)
	require.Error(t, err, "a kernel that cannot complete a chunk stops the loop")
	assert.Zero(t, asked)
}

func TestReclaimBoundedKeepsItsBudget(t *testing.T) {
	t.Parallel()
	g := &fakeGuest{inactive: 1 << 30}
	asked, err := ReclaimBounded(g.reclaimDir(t), 512<<20, 64<<20, 0, g.meminfo)
	require.NoError(t, err)
	assert.Zero(t, asked, "no chunk starts once the budget has passed")
}

// The floor's figure covers what the user and PTY cgroups miss: a workload in a cgroup envd does not
// manage shows up in the guest-wide use, and swapped-out memory is added on top.
func TestMappedOutsideUsed(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		swapTotal uint64
		want      uint64
	}{
		"without swap no mapped page is counted": {swapTotal: 0, want: 1024},
		"with swap every mapped page is counted": {swapTotal: 512, want: 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, MappedOutsideUsed(1024, map[string]uint64{"SwapTotal": tc.swapTotal}))
		})
	}
}

func TestWorkloadUsed(t *testing.T) {
	t.Parallel()
	const mib = uint64(1) << 20
	meminfo := func(total, avail, swapTotal, swapFree uint64) map[string]uint64 {
		return map[string]uint64{"MemTotal": total * mib, "MemAvailable": avail * mib, "SwapTotal": swapTotal * mib, "SwapFree": swapFree * mib}
	}

	for name, tc := range map[string]struct {
		cgroups uint64
		clean   uint64
		meminfo map[string]uint64
		want    uint64
	}{
		"the user and PTY cgroups hold the most":              {cgroups: 600 * mib, meminfo: meminfo(4048, 3800, 0, 0), want: 600 * mib},
		"their clean page cache is not in use":                {cgroups: 600 * mib, clean: 400 * mib, meminfo: meminfo(4048, 3800, 0, 0), want: 248 * mib},
		"a guest with swap keeps it counted":                  {cgroups: 600 * mib, clean: 400 * mib, meminfo: meminfo(4048, 3800, 1024, 1024), want: 600 * mib},
		"page cache above the usage counts nothing":           {cgroups: 100 * mib, clean: 200 * mib, meminfo: map[string]uint64{}, want: 0},
		"a customer cgroup counts through the guest-wide use": {cgroups: 100 * mib, meminfo: meminfo(4048, 1248, 0, 0), want: 2800 * mib},
		"swapped-out memory comes back when touched":          {cgroups: 100 * mib, meminfo: meminfo(4048, 1248, 1024, 512), want: (2800 + 512) * mib},
		"a meminfo without the fields counts the cgroups":     {cgroups: 100 * mib, meminfo: map[string]uint64{}, want: 100 * mib},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, WorkloadUsed(tc.cgroups, tc.clean, tc.meminfo))
		})
	}
}
