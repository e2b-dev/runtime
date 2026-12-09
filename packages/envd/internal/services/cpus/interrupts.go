package cpus

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

const (
	driverBlock   = "virtio_blk"
	driverNetwork = "virtio_net"
	driverEntropy = "virtio_rng"
	driverMemory  = "virtio_mem"
	driverBalloon = "virtio_balloon"

	// acpiEventInterrupt is the kernel's name for the interrupts of its ACPI event device.
	acpiEventInterrupt = "ACPI:Ged"
)

// interrupt is one interrupt request (IRQ) of a device in the guest.
type interrupt struct {
	number int
	// name is the kernel's name for the device: "virtio1", "ACPI:Ged".
	name string
	// driver is the device's virtio driver, empty when it is not a virtio device.
	driver string
	// cpus is where the interrupt is delivered now. A written affinity takes effect only
	// when the interrupt next fires. Never empty.
	cpus []int
}

func (irq interrupt) String() string {
	return fmt.Sprintf("irq %d (%s)", irq.number, strings.TrimSpace(irq.name+" "+irq.driver))
}

// movable reports whether the interrupt may leave CPU0: only block and network, which are
// busy enough for it to matter.
func (irq interrupt) movable() bool { return irq.driver == driverBlock || irq.driver == driverNetwork }

// promptable reports whether RequestInterrupt can make the interrupt fire. Only such an
// interrupt keeps a CPU online: any other could sit there idle for good.
func (irq interrupt) promptable() bool { return irq.movable() || irq.driver == driverEntropy }

// placed reports whether the interrupt is placed at all. Those that are not promptable
// are pinned to CPU0, which never goes offline, and move there when the host next raises
// them. An interrupt of any other device is left to the kernel.
func (irq interrupt) placed() bool {
	return irq.promptable() || irq.driver == driverMemory || irq.driver == driverBalloon || irq.name == acpiEventInterrupt
}

// interruptSysfs is the guest kernel's interface to interrupts and their devices.
type interruptSysfs interface {
	Interrupts() ([]interrupt, error)
	// SetAffinity asks for an interrupt to be delivered to cpu.
	SetAffinity(number, cpu int) error
	// RequestInterrupt asks the device to raise its interrupt and does not wait. It does
	// nothing for an interrupt that is not promptable.
	RequestInterrupt(irq interrupt)
}

// interruptPlacer keeps interrupts off a CPU that is about to go offline.
//
// The kernel moves the interrupts of a CPU that goes offline. On the IO-APIC it masks
// each one for the move, and an edge its device raises meanwhile is lost. A device that
// waits for its last edge to be handled then stays silent for good.
//
// A written affinity is applied inside the interrupt's handler the next time it fires,
// where nothing is lost. So the placer writes the affinity and waits for the interrupt
// to fire, and the caller keeps the CPU online until it has.
type interruptPlacer struct {
	sys interruptSysfs
	// moveBudget is how long the interrupts on one CPU may take to leave it.
	moveBudget time.Duration
	// unpromptedWait is the part of moveBudget before the devices are asked.
	unpromptedWait time.Duration
	pollInterval   time.Duration
}

// movableInterruptCPUs is the CPU for each movable interrupt, by number, when online are
// the CPUs in use: block first, then network, on CPU 1, 2 and so on. CPU0 comes last
// because it serves every other interrupt.
func movableInterruptCPUs(interrupts []interrupt, online []int) map[int]int {
	var movable []interrupt
	for _, irq := range interrupts {
		if irq.movable() {
			movable = append(movable, irq)
		}
	}
	slices.SortFunc(movable, func(a, b interrupt) int {
		return cmp.Or(cmp.Compare(a.driver, b.driver), cmp.Compare(a.number, b.number))
	})

	order := slices.DeleteFunc(slices.Clone(online), func(cpu int) bool { return cpu == 0 })
	if len(order) < len(online) {
		order = append(order, 0)
	}
	placed := make(map[int]int, len(movable))
	for i, irq := range movable {
		if len(order) > 0 {
			placed[irq.number] = order[i%len(order)]
		}
	}

	return placed
}

// steer writes each interrupt's affinity: its CPU in cpus, or CPU0. A repeated write
// withdraws a move asked for earlier. It returns the interrupts not yet there.
func (p interruptPlacer) steer(interrupts []interrupt, cpus map[int]int) (moving []interrupt, err error) {
	for _, irq := range interrupts {
		cpu := cpus[irq.number]
		if setErr := p.sys.SetAffinity(irq.number, cpu); setErr != nil {
			err = errors.Join(err, fmt.Errorf("%s to cpu%d: %w", irq, cpu, setErr))
		} else if !slices.Equal(irq.cpus, []int{cpu}) {
			moving = append(moving, irq)
		}
	}

	return moving, err
}

// placedInterrupts lists the interrupts that are placed.
func (p interruptPlacer) placedInterrupts() ([]interrupt, error) {
	interrupts, err := p.sys.Interrupts()

	return slices.DeleteFunc(interrupts, func(irq interrupt) bool { return !irq.placed() }), err
}

// pinFixedInterrupts steers every placed interrupt that is not movable to CPU0 and does
// not wait: one only the host raises moves when the host next raises it.
func (p interruptPlacer) pinFixedInterrupts() error {
	interrupts, err := p.placedInterrupts()
	if err != nil {
		return err
	}
	moving, err := p.steer(slices.DeleteFunc(interrupts, interrupt.movable), nil)
	for _, irq := range moving {
		p.sys.RequestInterrupt(irq)
	}

	return err
}

// placeMovableInterrupts steers every placed interrupt to its CPU among online and does
// not wait.
func (p interruptPlacer) placeMovableInterrupts(online []int) error {
	interrupts, err := p.placedInterrupts()
	if err != nil {
		return err
	}
	_, err = p.steer(interrupts, movableInterruptCPUs(interrupts, online))

	return err
}

// moveInterruptsOff makes the promptable interrupts on cpu leave it for the CPUs in
// remaining, or fails after moveBudget. They get unpromptedWait to fire by themselves,
// then their devices are asked. A movable interrupt elsewhere keeps its place; writing
// its affinity again withdraws a move onto cpu it has not made yet. A failed write
// matters only when an interrupt then stays on cpu.
func (p interruptPlacer) moveInterruptsOff(ctx context.Context, cpu int, remaining []int) error {
	interrupts, err := p.placedInterrupts()
	if err != nil {
		return err
	}
	cpus := movableInterruptCPUs(interrupts, remaining)
	for _, irq := range interrupts {
		if irq.movable() && !slices.Contains(irq.cpus, cpu) {
			cpus[irq.number] = irq.cpus[0]
		}
	}
	_, steerErr := p.steer(interrupts, cpus)

	if interrupts, err = p.awaitInterruptsOff(ctx, cpu, p.unpromptedWait); err != nil {
		return err
	}
	for _, irq := range interrupts {
		p.sys.RequestInterrupt(irq)
	}
	if interrupts, err = p.awaitInterruptsOff(ctx, cpu, p.moveBudget-p.unpromptedWait); err != nil {
		return err
	}
	if len(interrupts) > 0 {
		return errors.Join(fmt.Errorf("interrupts did not move: %v", interrupts), steerErr)
	}

	return nil
}

// awaitInterruptsOff returns the promptable interrupts still on cpu, once there are none
// or timeout has passed.
func (p interruptPlacer) awaitInterruptsOff(ctx context.Context, cpu int, timeout time.Duration) ([]interrupt, error) {
	deadline := time.Now().Add(timeout)
	for {
		interrupts, err := p.sys.Interrupts()
		interrupts = slices.DeleteFunc(interrupts, func(irq interrupt) bool {
			return !slices.Contains(irq.cpus, cpu) || !irq.promptable()
		})
		if err != nil || len(interrupts) == 0 || !time.Now().Before(deadline) {
			return interrupts, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(p.pollInterval):
		}
	}
}
