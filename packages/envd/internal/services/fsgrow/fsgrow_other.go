//go:build !linux

package fsgrow

import "context"

// Grower supports no filesystem: growing one is a Linux-only kernel feature.
type Grower struct{}

func New() Grower { return Grower{} }

func (Grower) Grow(context.Context, string, uint64) (Result, error) {
	return Result{}, ErrUnsupported
}
