//go:build linux

// Command diskload runs in the guest: parallel O_DIRECT writers that read each
// write back, until the duration ends. It prints one JSON line. A request the
// disk loses shows as a run that never ends or as a huge max latency, and a
// write it drops as other bytes: every 16 bytes name the pass that wrote them,
// the worker and their place in its file.
package main

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"sync"
	"syscall"
	"time"
)

const (
	workers  = 8
	ioSize   = 64 << 10
	fileSize = 16 << 20
)

type file interface {
	io.ReaderAt
	io.WriterAt
}

func main() {
	dir := os.Args[1]
	seconds, _ := strconv.Atoi(os.Args[2])
	var (
		mu        sync.Mutex
		wg        sync.WaitGroup
		requests  int
		errs      []string
		slowest   time.Duration
		completed int
	)
	stop := time.Now().Add(time.Duration(seconds) * time.Second)
	for w := range workers {
		wg.Go(func() {
			n, worst, err := workOn(fmt.Sprintf("%s/load-%d", dir, w), uint32(w), stop)
			mu.Lock()
			defer mu.Unlock()
			requests += n
			slowest = max(slowest, worst)
			completed++
			if err != nil {
				errs = append(errs, err.Error())
			}
		})
	}
	wg.Wait()
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{
		"requests": requests, "errors": errs, "max_latency_ms": slowest.Milliseconds(), "workers_finished": completed,
	}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func workOn(path string, worker uint32, stop time.Time) (int, time.Duration, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|syscall.O_DIRECT, 0o600)
	if err != nil {
		return 0, 0, err
	}
	defer os.Remove(path)
	defer f.Close()
	mem, err := syscall.Mmap(-1, 0, 2*ioSize, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
	if err != nil {
		return 0, 0, err
	}

	return work(f, mem, worker, func(int) bool { return time.Now().Before(stop) })
}

// mem has to hold two requests.
func work(f file, mem []byte, worker uint32, more func(request int) bool) (n int, worst time.Duration, err error) {
	out, in := mem[:ioSize], mem[ioSize:2*ioSize]
	for i := 0; more(i); i++ {
		off := int64(i) * ioSize % fileSize
		pass := uint64(int64(i) * ioSize / fileSize)
		fill(out, pass, worker, off)
		start := time.Now()
		if _, err := f.WriteAt(out, off); err != nil {
			return n, worst, fmt.Errorf("write %d: %w", i, err)
		}
		if _, err := f.ReadAt(in, off); err != nil {
			return n, worst, fmt.Errorf("read %d: %w", i, err)
		}
		worst = max(worst, time.Since(start))
		if err := verify(in, pass, worker, off); err != nil {
			return n, worst, fmt.Errorf("request %d: %w", i, err)
		}
		n += 2
	}

	return n, worst, nil
}

func fill(p []byte, pass uint64, worker uint32, off int64) {
	for j := 0; j < len(p); j += 16 {
		binary.LittleEndian.PutUint64(p[j:], pass)
		binary.LittleEndian.PutUint32(p[j+8:], worker)
		binary.LittleEndian.PutUint32(p[j+12:], uint32(off)+uint32(j))
	}
}

func verify(p []byte, pass uint64, worker uint32, off int64) error {
	for j := 0; j < len(p); j += 16 {
		gotPass, gotWorker, gotAt := binary.LittleEndian.Uint64(p[j:]), binary.LittleEndian.Uint32(p[j+8:]), binary.LittleEndian.Uint32(p[j+12:])
		if gotPass != pass || gotWorker != worker || gotAt != uint32(off)+uint32(j) {
			return fmt.Errorf("at %d of worker %d, pass %d: read back pass %d of worker %d at %d", off+int64(j), worker, pass, gotPass, gotWorker, gotAt)
		}
	}

	return nil
}
