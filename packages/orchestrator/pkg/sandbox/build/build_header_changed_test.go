//go:build linux

package build

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

func closed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func TestHeaderChangedClosesOnSwap(t *testing.T) {
	t.Parallel()
	f := &File{}
	first := f.HeaderChanged()
	require.False(t, closed(first), "closed before any swap")
	h := &header.Header{}
	f.SwapHeader(h)
	<-first
	second := f.HeaderChanged()
	assert.False(t, f.SwapHeaderIfCurrent(&header.Header{}, &header.Header{}), "stale old header must not swap")
	require.False(t, closed(second), "a refused swap must not notify")
	assert.True(t, f.SwapHeaderIfCurrent(h, &header.Header{}))
	<-second
}
