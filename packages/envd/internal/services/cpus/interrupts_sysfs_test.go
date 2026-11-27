//go:build unix

package cpus

import (
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/envd/internal/reaper"
)

// newInterruptTree is a kernelInterruptSysfs over an empty directory tree.
func newInterruptTree(t *testing.T) kernelInterruptSysfs {
	t.Helper()

	root := t.TempDir()
	k := kernelInterruptSysfs{
		irqDir:        filepath.Join(root, "irq"),
		virtioDir:     filepath.Join(root, "virtio"),
		procDir:       filepath.Join(root, "proc"),
		entropyDevice: filepath.Join(root, "hwrng"),
		children:      &reaper.Registry{},
		prompting:     &sync.Map{},
	}
	for _, dir := range []string{k.irqDir, k.virtioDir, k.procDir} {
		require.NoError(t, os.Mkdir(dir, 0o755))
	}

	return k
}

func writeFile(t *testing.T, content string, path ...string) {
	t.Helper()

	file := filepath.Join(path...)
	require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o755))
	require.NoError(t, os.WriteFile(file, []byte(content), 0o644))
}

// The tree holds the interrupts two real guests showed, an MSI vector, an interrupt
// nobody uses, one not delivered anywhere, one freed during the listing, and a stray
// directory.
func TestKernelInterrupts(t *testing.T) {
	t.Parallel()

	k := newInterruptTree(t)
	for number, irq := range map[int]struct{ chip, name, driver, cpus string }{
		24: {ioAPIC, acpiEventInterrupt, "", "0"},
		25: {ioAPIC, acpiEventInterrupt, "", "1"},
		26: {ioAPIC, "virtio0", "virtio_balloon", "0"},
		27: {ioAPIC, "virtio1", driverBlock, "1"},
		28: {ioAPIC, "virtio2", driverNetwork, "0"},
		29: {ioAPIC, "virtio3", driverEntropy, "0"},
		30: {ioAPIC, "virtio4", "virtio_mem", "1"},
		4:  {ioAPIC, "ttyS0", "", "0"},
		31: {ioAPIC, "", "", "0"},
		34: {ioAPIC, "virtio7", "", ""},
		40: {"PCI-MSI", "virtio5-requests", "", "3"},
		// A name that only looks like a device must not be followed as a path.
		32: {ioAPIC, "virtio1/../virtio1", "", "0"},
	} {
		n := strconv.Itoa(number)
		writeFile(t, irq.chip+"\n", k.irqDir, n, "chip_name")
		writeFile(t, irq.name+"\n", k.irqDir, n, "actions")
		writeFile(t, irq.cpus+"\n", k.procDir, n, "effective_affinity_list")
		if irq.driver != "" {
			require.NoError(t, os.Mkdir(filepath.Join(k.virtioDir, irq.name), 0o755))
			require.NoError(t, os.Symlink("../../drivers/"+irq.driver, filepath.Join(k.virtioDir, irq.name, "driver")))
		}
	}
	require.NoError(t, os.Mkdir(filepath.Join(k.irqDir, "33"), 0o755))
	writeFile(t, ioAPIC, k.irqDir, "stray", "chip_name")
	writeFile(t, "virtio8", k.irqDir, "stray", "actions")

	interrupts, err := k.Interrupts()

	require.NoError(t, err)
	assert.ElementsMatch(t, []interrupt{
		{number: 4, name: "ttyS0", cpus: []int{0}},
		{number: 24, name: acpiEventInterrupt, cpus: []int{0}},
		{number: 25, name: acpiEventInterrupt, cpus: []int{1}},
		{number: 26, name: "virtio0", driver: "virtio_balloon", cpus: []int{0}},
		{number: 27, name: "virtio1", driver: driverBlock, cpus: []int{1}},
		{number: 28, name: "virtio2", driver: driverNetwork, cpus: []int{0}},
		{number: 29, name: "virtio3", driver: driverEntropy, cpus: []int{0}},
		{number: 30, name: "virtio4", driver: "virtio_mem", cpus: []int{1}},
		{number: 32, name: "virtio1/../virtio1", cpus: []int{0}},
	}, interrupts)

	require.NoError(t, os.Remove(filepath.Join(k.procDir, "27", "effective_affinity_list")))
	_, err = k.Interrupts()
	require.Error(t, err, "an interrupt whose CPU cannot be read is not taken for one on no CPU")
}

func TestKernelSetAffinity(t *testing.T) {
	t.Parallel()

	k := newInterruptTree(t)
	writeFile(t, "0-7\n", k.procDir, "27", "smp_affinity_list")
	require.NoError(t, os.Mkdir(filepath.Join(k.procDir, "28"), 0o755))

	require.NoError(t, k.SetAffinity(27, 0))
	b, err := os.ReadFile(filepath.Join(k.procDir, "27", "smp_affinity_list"))
	require.NoError(t, err)
	assert.Equal(t, "0", string(b))

	require.ErrorIs(t, k.SetAffinity(28, 0), os.ErrNotExist)
	_, err = os.Stat(filepath.Join(k.procDir, "28", "smp_affinity_list"))
	require.ErrorIs(t, err, os.ErrNotExist, "a file the kernel did not create is never made up")
}

// isRead reports whether something reads the FIFO at path: opening its write end
// completes only once a reader has the other end.
func isRead(t *testing.T, path string) bool {
	t.Helper()

	opened := make(chan struct{})
	go func() {
		if f, err := os.OpenFile(path, os.O_WRONLY, 0); err == nil {
			f.Close()
			close(opened)
		}
	}()
	select {
	case <-opened:
		return true
	case <-time.After(time.Second):
		// Release the opener so it does not outlive the test.
		if f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0); err == nil {
			f.Close()
		}

		return false
	}
}

func TestKernelRequestInterrupt(t *testing.T) {
	t.Parallel()

	k := newInterruptTree(t)
	require.NoError(t, syscall.Mkfifo(k.entropyDevice, 0o644))
	serial := filepath.Join(k.virtioDir, "virtio1", "block", "vda", "serial")
	require.NoError(t, os.MkdirAll(filepath.Dir(serial), 0o755))
	require.NoError(t, syscall.Mkfifo(serial, 0o644))
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	k.metadataAddr = listener.Addr().String()

	asking := func() int {
		pids, release := k.children.ExportHold()
		release()

		return len(pids)
	}
	entropy := interrupt{number: 29, name: "virtio3", driver: driverEntropy}
	block := interrupt{number: 27, name: "virtio1", driver: driverBlock}

	// Only the host raises these interrupts, so nothing is read for them.
	k.RequestInterrupt(interrupt{number: 30, name: "virtio4", driver: driverMemory})
	k.RequestInterrupt(interrupt{number: 25, name: acpiEventInterrupt})
	assert.False(t, isRead(t, k.entropyDevice))
	assert.False(t, isRead(t, serial))

	k.RequestInterrupt(block)
	assert.True(t, isRead(t, serial), "a block device is asked for its serial number")
	assert.False(t, isRead(t, k.entropyDevice))
	eventually(t, func() bool { return asking() == 0 })

	// A device that does not answer is asked once, in a child, and others are still asked.
	k.RequestInterrupt(entropy)
	k.RequestInterrupt(entropy)
	eventually(t, func() bool { return asking() == 1 })
	require.Never(t, func() bool { return asking() > 1 }, 200*time.Millisecond, 10*time.Millisecond)
	k.RequestInterrupt(block)
	assert.True(t, isRead(t, serial))

	assert.True(t, isRead(t, k.entropyDevice))
	eventually(t, func() bool { return asking() == 0 })
	k.RequestInterrupt(entropy)
	assert.True(t, isRead(t, k.entropyDevice), "it is asked again once it has answered")

	k.RequestInterrupt(interrupt{number: 28, name: "virtio2", driver: driverNetwork})
	tcp, ok := listener.(*net.TCPListener)
	require.True(t, ok)
	require.NoError(t, tcp.SetDeadline(time.Now().Add(5*time.Second)))
	conn, err := listener.Accept()
	require.NoError(t, err, "the network device gets a connection to the metadata service")
	conn.Close()
}
