// Package volumefilter validates and matches the deny list of a sandbox
// volume mount.
//
// A deny entry is a path relative to the volume root: '/'-separated, without
// a leading '/', and without empty, "." or ".." segments. A trailing '/' is
// accepted and ignored. An entry hides that path and, when it is a
// directory, everything below it. Matching is exact and case-sensitive per
// segment.
package volumefilter

import (
	"errors"
	"fmt"
	"path"
	"strings"
)

const (
	// MaxEntriesPerMount caps the deny entries of one volume mount.
	MaxEntriesPerMount = 20_000

	// MaxBytesPerSandbox caps the summed length of the deny entries of all
	// volume mounts of one sandbox, so the create request and the stored
	// sandbox record stay bounded.
	MaxBytesPerSandbox = 2 << 20 // 2 MiB
)

var ErrInvalidEntry = errors.New("invalid deny entry")

// ValidateEntry reports why entry is not a valid deny entry, or nil.
func ValidateEntry(entry string) error {
	if entry == "" {
		return fmt.Errorf("%w: empty entry", ErrInvalidEntry)
	}

	if strings.IndexByte(entry, 0) >= 0 {
		return fmt.Errorf("%w %q: contains a NUL byte", ErrInvalidEntry, entry)
	}

	if strings.HasPrefix(entry, "/") {
		return fmt.Errorf("%w %q: must be relative to the volume root (no leading '/')", ErrInvalidEntry, entry)
	}

	for segment := range strings.SplitSeq(strings.TrimSuffix(entry, "/"), "/") {
		switch segment {
		case "":
			return fmt.Errorf("%w %q: empty path segment", ErrInvalidEntry, entry)
		case ".", "..":
			return fmt.Errorf("%w %q: '.' and '..' segments are not allowed", ErrInvalidEntry, entry)
		}
	}

	return nil
}

// Validate checks every entry of one mount's deny list and the entry count.
func Validate(deny []string) error {
	if len(deny) > MaxEntriesPerMount {
		return fmt.Errorf("%w: %d entries exceed the limit of %d per mount", ErrInvalidEntry, len(deny), MaxEntriesPerMount)
	}

	for i, entry := range deny {
		if err := ValidateEntry(entry); err != nil {
			return fmt.Errorf("entry #%d: %w", i, err)
		}
	}

	return nil
}

// Rules is a parsed deny list. A nil *Rules hides nothing.
type Rules struct {
	// denied holds every entry without its trailing '/'.
	denied map[string]struct{}
	// ancestors holds every strict ancestor of a denied path ("" excluded):
	// moving one of them would move a denied subtree out from under its rule.
	ancestors map[string]struct{}
}

// New parses deny. An invalid entry, or too many entries, is an error, so a
// caller enforcing the list fails closed. An empty list returns nil.
func New(deny []string) (*Rules, error) {
	if err := Validate(deny); err != nil {
		return nil, err
	}

	if len(deny) == 0 {
		return nil, nil
	}

	r := &Rules{
		denied:    make(map[string]struct{}, len(deny)),
		ancestors: make(map[string]struct{}),
	}
	for _, entry := range deny {
		p := strings.TrimSuffix(entry, "/")
		r.denied[p] = struct{}{}

		for i := strings.LastIndexByte(p, '/'); i > 0; i = strings.LastIndexByte(p[:i], '/') {
			r.ancestors[p[:i]] = struct{}{}
		}
	}

	return r, nil
}

// Empty reports whether the rules hide nothing.
func (r *Rules) Empty() bool {
	return r == nil || len(r.denied) == 0
}

// clean turns a path inside the volume, with or without a leading '/', into
// the form the rules are stored in: no leading or trailing '/', "" for the root.
func clean(name string) string {
	return path.Clean("/" + name)[1:]
}

// Denied reports whether name, a path inside the volume, is denied: it or
// one of its ancestors matches an entry. The path is cleaned lexically
// first. The cost is O(depth of name), independent of the number of entries.
func (r *Rules) Denied(name string) bool {
	if r.Empty() {
		return false
	}

	p := clean(name)
	for p != "" {
		if _, ok := r.denied[p]; ok {
			return true
		}

		i := strings.LastIndexByte(p, '/')
		if i < 0 {
			return false
		}
		p = p[:i]
	}

	return false
}

// ContainsDenied reports whether name is the root or a strict ancestor of a
// denied path, i.e. whether a denied path lies somewhere below it.
func (r *Rules) ContainsDenied(name string) bool {
	if r.Empty() {
		return false
	}

	p := clean(name)
	if p == "" {
		return true
	}

	_, ok := r.ancestors[p]

	return ok
}
