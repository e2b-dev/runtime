package cpus

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/e2b-dev/infra/packages/envd/internal/host"
	"github.com/e2b-dev/infra/packages/envd/internal/reaper"
	"github.com/e2b-dev/infra/packages/envd/internal/reexec"
)

// ioAPIC is the kernel's name for the only interrupt controller whose interrupts are
// placed. Others, such as MSI, are left to their drivers.
const ioAPIC = "IO-APIC"

// readOnce is the child that reads a file once. The kernel waits for a block device's
// answer in a way that cannot be interrupted or killed, and a thread of envd stuck there
// would block a live upgrade. 512 bytes is more than the kernel buffers for the entropy
// device, so the read reaches it.
var readOnce = reexec.Define("read-once", func(args []string) error {
	if len(args) != 1 {
		return errors.New("usage: read-once PATH")
	}
	f, err := os.Open(args[0])
	if err != nil {
		return err
	}
	defer f.Close()
	_, _ = f.Read(make([]byte, 512))

	return nil
})

// kernelInterruptSysfs is the interruptSysfs of the running kernel.
type kernelInterruptSysfs struct {
	irqDir        string
	virtioDir     string
	procDir       string
	entropyDevice string
	// metadataAddr is the hypervisor's metadata service, answered inside the network
	// device: a connection to it makes the network interrupt fire.
	metadataAddr string
	children     *reaper.Registry
	// prompting holds the numbers of the interrupts whose device has been asked and has
	// not answered yet.
	prompting *sync.Map
}

func newKernelInterruptPlacer(children *reaper.Registry) interruptPlacer {
	return interruptPlacer{
		sys: kernelInterruptSysfs{
			children:      children,
			prompting:     &sync.Map{},
			irqDir:        "/sys/kernel/irq",
			virtioDir:     "/sys/bus/virtio/devices",
			procDir:       "/proc/irq",
			entropyDevice: "/dev/hwrng",
			metadataAddr:  net.JoinHostPort(host.MMDSAddress, "80"),
		},
		moveBudget:     time.Second,
		unpromptedWait: 100 * time.Millisecond,
		pollInterval:   10 * time.Millisecond,
	}
}

func (k kernelInterruptSysfs) Interrupts() ([]interrupt, error) {
	entries, err := os.ReadDir(k.irqDir)
	if err != nil {
		return nil, err
	}
	var interrupts []interrupt
	for _, entry := range entries {
		// An unused interrupt has no name; one just freed has no files.
		name := k.readAttr(entry.Name(), "actions")
		if name == "" || k.readAttr(entry.Name(), "chip_name") != ioAPIC {
			continue
		}
		number, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		cpus, err := readMaskFile(filepath.Join(k.procDir, entry.Name(), "effective_affinity_list"))
		if err != nil {
			return nil, err
		}
		if len(cpus) == 0 {
			continue // not delivered anywhere yet
		}
		interrupts = append(interrupts, interrupt{number: number, name: name, driver: k.virtioDriver(name), cpus: cpus})
	}

	return interrupts, nil
}

// virtioDriver is the driver of the virtio device called name, empty when there is none.
// A name with a path separator is refused.
func (k kernelInterruptSysfs) virtioDriver(name string) string {
	driver, err := os.Readlink(filepath.Join(k.virtioDir, name, "driver"))
	if err != nil || strings.ContainsRune(name, filepath.Separator) {
		return ""
	}

	return filepath.Base(driver)
}

func (k kernelInterruptSysfs) readAttr(number, attr string) string {
	b, _ := os.ReadFile(filepath.Join(k.irqDir, number, attr))

	return strings.TrimSpace(string(b))
}

// SetAffinity writes the affinity; the kernel applies it when the interrupt next fires.
func (k kernelInterruptSysfs) SetAffinity(number, cpu int) error {
	// No O_CREATE: the kernel made the file, or the path is wrong.
	f, err := os.OpenFile(filepath.Join(k.procDir, strconv.Itoa(number), "smp_affinity_list"), os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		return err
	}
	_, err = f.WriteString(strconv.Itoa(cpu))
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}

	return err
}

// RequestInterrupt does not wait: a device that never answers would block the worker for
// good. Such a device is asked once, not again on every call.
func (k kernelInterruptSysfs) RequestInterrupt(irq interrupt) {
	if _, asked := k.prompting.LoadOrStore(irq.number, struct{}{}); asked {
		return
	}
	go func() {
		defer k.prompting.Delete(irq.number)

		switch irq.driver {
		case driverBlock:
			// The device answers a read of its serial number without reading data.
			serials, _ := filepath.Glob(filepath.Join(k.virtioDir, irq.name, "block", "*", "serial"))
			for _, serial := range serials {
				_ = k.children.Run(readOnce.Exec(serial))
			}
		case driverEntropy:
			_ = k.children.Run(readOnce.Exec(k.entropyDevice))
		case driverNetwork:
			dialer := net.Dialer{Timeout: time.Second}
			if conn, err := dialer.DialContext(context.Background(), "tcp", k.metadataAddr); err == nil {
				conn.Close()
			}
		}
	}()
}
