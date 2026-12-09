package cpus

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// firing is what makes a fake interrupt fire.
type firing int

const (
	// onlyFromHost interrupts fire when the test says the host raised them.
	onlyFromHost firing = iota
	byItself
	whenAsked
)

// fakeInterrupt applies a written affinity when it fires, as the kernel does.
type fakeInterrupt struct {
	interrupt

	fires firing
	// wanted is the CPU last written for the interrupt.
	wanted int
}

func newFakeInterrupt(number int, name, driver string, cpu int, fires firing) *fakeInterrupt {
	return &fakeInterrupt{interrupt: interrupt{number: number, name: name, driver: driver, cpus: []int{cpu}}, fires: fires, wanted: cpu}
}

// fakeInterrupts is an in-memory interruptSysfs.
type fakeInterrupts struct {
	mu         sync.Mutex
	interrupts []*fakeInterrupt
	// err fails every listing and writeErr every affinity write.
	err, writeErr error
	asked         []int
}

func newFakeInterrupts(interrupts ...*fakeInterrupt) *fakeInterrupts {
	return &fakeInterrupts{interrupts: interrupts}
}

func testInterruptPlacer(sys interruptSysfs) interruptPlacer {
	return interruptPlacer{sys: sys, moveBudget: 200 * time.Millisecond, unpromptedWait: 40 * time.Millisecond, pollInterval: time.Millisecond}
}

func (f *fakeInterrupts) Interrupts() ([]interrupt, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	var interrupts []interrupt
	for _, irq := range f.interrupts {
		if irq.fires == byItself {
			irq.cpus = []int{irq.wanted}
		}
		interrupts = append(interrupts, irq.interrupt)
	}

	return interrupts, f.err
}

func (f *fakeInterrupts) SetAffinity(number, cpu int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.writeErr == nil {
		f.find(number).wanted = cpu
	}

	return f.writeErr
}

func (f *fakeInterrupts) RequestInterrupt(irq interrupt) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.asked = append(f.asked, irq.number)
	if fl := f.find(irq.number); fl.fires == whenAsked {
		fl.cpus = []int{fl.wanted}
	}
}

func (f *fakeInterrupts) find(number int) *fakeInterrupt {
	for _, irq := range f.interrupts {
		if irq.number == number {
			return irq
		}
	}
	panic("no such interrupt")
}

// hostRaises fires an interrupt the way the host does, for instance on a snapshot
// restore.
func (f *fakeInterrupts) hostRaises(number int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	irq := f.find(number)
	irq.cpus = []int{irq.wanted}
}

// cpus is where each interrupt is delivered now, by number. Reading it fires none.
func (f *fakeInterrupts) cpus() map[int]int {
	f.mu.Lock()
	defer f.mu.Unlock()

	cpus := make(map[int]int)
	for _, irq := range f.interrupts {
		cpus[irq.number] = irq.cpus[0]
	}

	return cpus
}

// cpusOnceFired is cpus after the interrupts that fire by themselves have done so.
func (f *fakeInterrupts) cpusOnceFired() map[int]int {
	_, _ = f.Interrupts()

	return f.cpus()
}

// atRisk is the interrupts that must not be on cpu when it goes offline: the block,
// network and entropy ones on it or asked onto it. Reading it fires none.
func (f *fakeInterrupts) atRisk(cpu int) (numbers []int) {
	f.mu.Lock()
	defer f.mu.Unlock()

	for _, irq := range f.interrupts {
		mustLeave := irq.driver == "virtio_blk" || irq.driver == "virtio_net" || irq.driver == "virtio_rng"
		if mustLeave && (irq.cpus[0] == cpu || irq.wanted == cpu) {
			numbers = append(numbers, irq.number)
		}
	}

	return numbers
}

// watchOfflines records the interrupts at risk on each CPU at the moment it goes offline.
func watchOfflines(sys *fakeCPUSysfs, interrupts *fakeInterrupts) *[]int {
	var atRisk []int
	sys.setHook(func(cpu int, online bool) error {
		if !online {
			atRisk = append(atRisk, interrupts.atRisk(cpu)...)
		}

		return nil
	})

	return &atRisk
}

func newInterruptManager(t *testing.T, sys *fakeCPUSysfs, interrupts *fakeInterrupts) *manager {
	t.Helper()

	m := newTestManager(t, sys)
	m.interrupts = testInterruptPlacer(interrupts)

	return m
}

// reconcileTo runs one reconcile toward target, bounded so that a run that never settles
// fails the test.
func reconcileTo(t *testing.T, m *manager, target int) error {
	t.Helper()

	require.NoError(t, m.SetTarget(target))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := m.reconcile(ctx)

	return err
}

func TestMovableInterruptCPUs(t *testing.T) {
	t.Parallel()

	interrupts := []interrupt{
		{number: 27, driver: driverNetwork},
		{number: 30, driver: "virtio_mem"},
		{number: 28, driver: driverBlock},
		{number: 29, driver: driverEntropy},
		{number: 24, name: acpiEventInterrupt},
		{number: 31, driver: "virtiofs"},
	}
	for name, tc := range map[string]struct {
		online []int
		want   map[int]int
	}{
		"one CPU":    {[]int{0}, map[int]int{28: 0, 27: 0}},
		"two CPUs":   {[]int{0, 1}, map[int]int{28: 1, 27: 0}},
		"four CPUs":  {[]int{0, 1, 2, 3}, map[int]int{28: 1, 27: 2}},
		"eight CPUs": {[]int{0, 1, 2, 3, 4, 5, 6, 7}, map[int]int{28: 1, 27: 2}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tc.want, movableInterruptCPUs(interrupts, tc.online), "block on CPU 1, network on CPU 2, CPU0 last; no other interrupt is placed")
		})
	}

	twoDisks := append(interrupts, interrupt{number: 26, driver: driverBlock})
	assert.Equal(t, map[int]int{26: 1, 28: 0, 27: 1}, movableInterruptCPUs(twoDisks, []int{0, 1}), "block interrupts in number order, then the CPUs again")
}

// The property the package exists for: no block, network or entropy interrupt is
// delivered to a CPU, or on its way there, at the moment that CPU goes offline. A quiet
// interrupt of any other device does not keep the CPU online.
func TestCPUGoesOfflineOnlyAfterItsInterruptsLeft(t *testing.T) {
	t.Parallel()

	sys := newFakeCPUSysfs(4, 4)
	interrupts := newFakeInterrupts(
		newFakeInterrupt(27, "virtio1", driverBlock, 1, whenAsked),
		newFakeInterrupt(28, "virtio2", driverNetwork, 3, byItself),
		newFakeInterrupt(29, "virtio3", driverEntropy, 2, whenAsked),
		newFakeInterrupt(30, "virtio4", "virtio_mem", 2, onlyFromHost),
		newFakeInterrupt(26, "virtio0", "virtio_balloon", 3, onlyFromHost),
		newFakeInterrupt(25, "ACPI:Ged", "", 1, onlyFromHost),
		newFakeInterrupt(4, "ttyS0", "", 2, onlyFromHost),
	)
	atRisk := watchOfflines(sys, interrupts)

	require.NoError(t, reconcileTo(t, newInterruptManager(t, sys, interrupts), 1))

	assert.Equal(t, []int{0}, sys.onlineCPUs())
	assert.Empty(t, *atRisk)
	assert.Equal(t, map[int]int{27: 0, 28: 0, 29: 0, 30: 2, 26: 3, 25: 1, 4: 2}, interrupts.cpus())

	for _, quiet := range []int{30, 26, 25, 4} {
		interrupts.hostRaises(quiet)
	}
	assert.Equal(t, map[int]int{27: 0, 28: 0, 29: 0, 30: 0, 26: 0, 25: 0, 4: 2}, interrupts.cpus(),
		"the pinned ones go to CPU0 when the host next raises them; the serial port's is left to the kernel")
}

func TestCPUStaysOnlineWhileAnInterruptStays(t *testing.T) {
	t.Parallel()

	sys := newFakeCPUSysfs(4, 4)
	interrupts := newFakeInterrupts(
		newFakeInterrupt(29, "virtio3", driverEntropy, 3, onlyFromHost),
		newFakeInterrupt(28, "virtio2", driverNetwork, 3, byItself),
	)
	m := newInterruptManager(t, sys, interrupts)
	m.interrupts.moveBudget, m.interrupts.unpromptedWait = 20*time.Millisecond, 5*time.Millisecond

	err := reconcileTo(t, m, 2)
	require.ErrorContains(t, err, "cpu3 stays online")
	require.ErrorContains(t, err, "irq 29 (virtio3 virtio_rng)")
	assert.NotContains(t, err.Error(), "irq 28", "an interrupt that left is not blamed")
	assert.Equal(t, []int{0, 1, 2, 3}, sys.onlineCPUs())

	m.Start(t.Context())
	eventually(t, func() bool { return m.Status().Attempts >= m.maxStalled })
	assert.Equal(t, []int{0, 1, 2, 3}, sys.onlineCPUs(), "giving up leaves the CPU online")

	interrupts.hostRaises(29)
	require.NoError(t, m.SetTarget(2))
	eventuallyOnline(t, sys, 2)
}

func TestInterruptsGetTimeToFireBeforeTheirDeviceIsAsked(t *testing.T) {
	t.Parallel()

	sys := newFakeCPUSysfs(2, 2)
	interrupts := newFakeInterrupts(
		newFakeInterrupt(27, "virtio1", driverBlock, 1, whenAsked),
		newFakeInterrupt(28, "virtio2", driverNetwork, 1, byItself),
	)
	started := time.Now()

	require.NoError(t, reconcileTo(t, newInterruptManager(t, sys, interrupts), 1))

	assert.Equal(t, []int{27}, interrupts.asked, "the interrupt that fired by itself is not asked")
	assert.GreaterOrEqual(t, time.Since(started), testInterruptPlacer(nil).unpromptedWait)
}

func TestShrinkMovesOnlyTheInterruptsOnLeavingCPUs(t *testing.T) {
	t.Parallel()

	sys := newFakeCPUSysfs(4, 4)
	interrupts := newFakeInterrupts(
		newFakeInterrupt(27, "virtio1", driverBlock, 0, byItself),
		newFakeInterrupt(28, "virtio2", driverNetwork, 3, byItself),
	)

	require.NoError(t, reconcileTo(t, newInterruptManager(t, sys, interrupts), 2))

	assert.Equal(t, map[int]int{27: 0, 28: 0}, interrupts.cpusOnceFired(),
		"the network interrupt takes its place on CPUs 0 and 1; the block interrupt stays although its place is CPU 1")
}

func TestGrowSpreadsBlockAndNetworkInterrupts(t *testing.T) {
	t.Parallel()

	sys := newFakeCPUSysfs(4, 1)
	interrupts := newFakeInterrupts(
		newFakeInterrupt(27, "virtio1", driverBlock, 0, byItself),
		newFakeInterrupt(28, "virtio2", driverNetwork, 0, byItself),
		newFakeInterrupt(29, "virtio3", driverEntropy, 0, byItself),
	)

	require.NoError(t, reconcileTo(t, newInterruptManager(t, sys, interrupts), 4))

	assert.Equal(t, map[int]int{27: 0, 28: 0, 29: 0}, interrupts.cpus(), "nothing waited for the moves")
	assert.Equal(t, map[int]int{27: 1, 28: 2, 29: 0}, interrupts.cpusOnceFired())
	assert.Empty(t, interrupts.asked)
}

// An interrupt asked onto a CPU has not moved there until it fires. If the CPU leaves
// first, the interrupt must not follow it.
func TestInterruptAskedOntoALeavingCPUIsTurnedBack(t *testing.T) {
	t.Parallel()

	sys := newFakeCPUSysfs(4, 1)
	interrupts := newFakeInterrupts(
		newFakeInterrupt(27, "virtio1", driverBlock, 0, byItself),
		newFakeInterrupt(28, "virtio2", driverNetwork, 0, onlyFromHost),
	)
	m := newInterruptManager(t, sys, interrupts)
	require.NoError(t, reconcileTo(t, m, 3))
	require.Equal(t, []int{28}, interrupts.atRisk(2), "the quiet network interrupt was asked onto CPU 2 and is still on CPU0")
	atRisk := watchOfflines(sys, interrupts)

	require.NoError(t, reconcileTo(t, m, 2))

	assert.Empty(t, *atRisk)
	interrupts.hostRaises(28)
	assert.Equal(t, map[int]int{27: 1, 28: 0}, interrupts.cpus(), "it stays where it was, and the block interrupt is not disturbed")
}

func TestStartPinsTheKnownInterruptsButBlockAndNetwork(t *testing.T) {
	t.Parallel()

	interrupts := newFakeInterrupts(
		newFakeInterrupt(27, "virtio1", driverBlock, 1, byItself),
		newFakeInterrupt(28, "virtio2", driverNetwork, 1, byItself),
		newFakeInterrupt(29, "virtio3", driverEntropy, 1, whenAsked),
		newFakeInterrupt(26, "virtio0", "virtio_balloon", 1, byItself),
		newFakeInterrupt(31, "virtio9", "virtiofs", 1, byItself),
		newFakeInterrupt(30, "virtio4", "virtio_mem", 1, onlyFromHost),
		newFakeInterrupt(25, "ACPI:Ged", "", 1, onlyFromHost),
	)
	m := newInterruptManager(t, newFakeCPUSysfs(2, 2), interrupts)

	m.Start(t.Context())

	eventually(t, func() bool { return interrupts.cpus()[29] == 0 })
	assert.Equal(t, map[int]int{27: 1, 28: 1, 29: 0, 26: 0, 31: 1, 30: 1, 25: 1}, interrupts.cpusOnceFired(),
		"the entropy device is asked; a device this package does not know is left alone; the interrupts only the host raises wait for it")

	interrupts.hostRaises(30)
	interrupts.hostRaises(25)
	assert.Equal(t, map[int]int{27: 1, 28: 1, 29: 0, 26: 0, 31: 1, 30: 0, 25: 0}, interrupts.cpus())

	// A move the guest asks for on a pinned interrupt is withdrawn after the next change.
	interrupts.mu.Lock()
	interrupts.find(30).wanted = 1
	interrupts.mu.Unlock()
	require.NoError(t, m.SetTarget(2))
	eventually(t, func() bool {
		interrupts.mu.Lock()
		defer interrupts.mu.Unlock()

		return interrupts.find(30).wanted == 0
	})
}

func TestUnreadableInterruptsKeepCPUsOnlineButLetThemComeOnline(t *testing.T) {
	t.Parallel()

	interrupts := newFakeInterrupts()
	interrupts.err = errors.New("no sysfs")

	up := newFakeCPUSysfs(4, 1)
	require.NoError(t, reconcileTo(t, newInterruptManager(t, up, interrupts), 2))
	assert.Equal(t, []int{0, 1}, up.onlineCPUs())

	down := newFakeCPUSysfs(4, 2)
	require.ErrorContains(t, reconcileTo(t, newInterruptManager(t, down, interrupts), 1), "no sysfs")
	assert.Equal(t, []int{0, 1}, down.onlineCPUs())

	readOnly := newFakeInterrupts(newFakeInterrupt(27, "virtio1", driverBlock, 1, byItself))
	readOnly.writeErr = errors.New("read-only")
	require.ErrorContains(t, reconcileTo(t, newInterruptManager(t, down, readOnly), 1), "irq 27 (virtio1 virtio_blk) to cpu0: read-only")
	assert.Equal(t, []int{0, 1}, down.onlineCPUs())

	elsewhere := newFakeInterrupts(newFakeInterrupt(27, "virtio1", driverBlock, 0, byItself))
	elsewhere.writeErr = errors.New("read-only")
	require.NoError(t, reconcileTo(t, newInterruptManager(t, down, elsewhere), 1), "a failed write for an interrupt on another CPU keeps none online")
	assert.Equal(t, []int{0}, down.onlineCPUs())
}
