//go:build linux

package base

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/buildcontext"
)

func TestDiskWritebackCacheKey(t *testing.T) {
	t.Parallel()

	with := func(buildContext buildcontext.BuildContext) buildcontext.BuildContext {
		buildContext.DiskWriteback = true

		return buildContext
	}
	off := inlineDataContext(true)
	assert.Equal(t, legacyLayerKey(), testLayerKey(off), "off keeps the key of every existing layer")
	assert.NotEqual(t, testLayerKey(off), testLayerKey(with(off)))
	assert.NotEqual(t, testLayerKey(fromTemplate(off)), testLayerKey(with(fromTemplate(off))),
		"steps on a parent template boot their own guest")
}
