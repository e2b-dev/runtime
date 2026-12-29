//go:build linux

package template

import (
	"errors"
	"slices"

	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// ReadsBuild reports whether anything this process pinned reads the build,
// or may turn out to: a pin holds an instance of it, or a pinned template's
// header names it or has not loaded yet. A sandbox on a later snapshot reads
// the data files of every earlier build its headers name, while its pin is
// under its own build.
//
// Only pins are seen. A template FetchNodeLocal returned is in no pin map,
// so what a sandbox running from one reads is not seen here.
func (c *Cache) ReadsBuild(buildID uuid.UUID) bool {
	reads := func(e *pinnedEntry) bool {
		// A pin is kept under the text its taker gave the build ID, so one ID
		// can be pinned under several spellings.
		if id, err := uuid.Parse(e.key); err == nil && id == buildID {
			return true
		}

		// A template of another kind cannot be asked what its headers name,
		// so it counts for every build.
		t, ok := e.tmpl.(*storageTemplate)

		return !ok || t.mayName(buildID)
	}

	// One hold for both questions: between two, a pin on the build's own
	// entry can replace the pin of a template that names it, and neither
	// look sees a reader.
	c.pinMu.Lock()
	defer c.pinMu.Unlock()

	for _, e := range c.pinned {
		if reads(e) {
			return true
		}
	}
	for e := range c.retired {
		if reads(e) {
			return true
		}
	}

	return false
}

// mayName reports whether a header of t names the build, or one still to
// come may: a header that has not loaded, or the deduped header a pause
// computes after it returns. That one can name a parent's build the
// provisional header does not, since dedup hands a page that did not change
// back to the build the parent read it from.
func (t *storageTemplate) mayName(buildID uuid.UUID) bool {
	// A header that is nil cannot be asked, so it counts as naming the build.
	names := func(h *header.Header) bool {
		return h == nil || slices.Contains(h.Mapping.Builds(), buildID)
	}

	for _, device := range []*utils.SetOnce[block.ReadonlyDevice]{t.memfile, t.rootfs} {
		dev, err := device.Result()
		if errors.Is(err, utils.NotSetError{}) || (err == nil && dev != nil && names(dev.Header())) {
			return true
		}
	}

	if t.durableMemfileHeader == nil {
		return false
	}
	h, err := t.durableMemfileHeader.Result()

	return errors.Is(err, utils.NotSetError{}) || (err == nil && names(h))
}

// DropBuild forgets the build in this cache and in the data-file store, and
// reports whether it did. It forgets nothing while ReadsBuild holds, while
// an entry of the build is still fetching, or while the store pins one of
// its data files. An entry is cached under the text its taker gave, so every
// key that parses to the ID is the build's.
//
// The look and the forget share one hold of extendMu, the lock every pin and
// every start takes: a start has either pinned first, and is seen, or finds
// no entry and admits its own, so none pins an entry that is being closed.
// The eviction callback of each cache closes what was forgotten, off this
// call.
//
// A writer is not seen: AddSnapshot puts a snapshot's data files in the
// store before it admits and pins the entry, so the caller must first rule
// out that the build is still being written.
func (c *Cache) DropBuild(buildID uuid.UUID) bool {
	c.extendMu.Lock()
	defer c.extendMu.Unlock()

	if c.ReadsBuild(buildID) {
		return false
	}

	// Items copies the entries in one hold of the cache's lock: an entry that
	// expires during the look cannot hide the ones behind it.
	var keys []string
	for key, item := range c.cache.Items() {
		if id, err := uuid.Parse(key); err != nil || id != buildID {
			continue
		}
		// A fetch still writes the entry's files, and Close would wait for it.
		if m, ok := item.Value().(markable); !ok || !m.devicesResolved() {
			return false
		}
		keys = append(keys, key)
	}
	if !c.buildStore.Forget(buildID) {
		return false
	}
	for _, key := range keys {
		c.cache.Delete(key)
	}

	return true
}
