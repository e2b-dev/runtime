package templates

import (
	"strings"

	"github.com/google/uuid"
)

const ManagedImagePrefix = "e2b://"

func ParseManagedImage(image string) (string, uuid.UUID, bool) {
	ref, ok := strings.CutPrefix(image, ManagedImagePrefix)
	if !ok {
		return "", uuid.Nil, false
	}
	name, revision, ok := strings.Cut(ref, ":")
	if !ok || name == "" || strings.ContainsAny(name, "/?#") {
		return "", uuid.Nil, false
	}
	id, err := uuid.Parse(revision)
	if err != nil || id == uuid.Nil || id.String() != revision {
		return "", uuid.Nil, false
	}

	return name, id, true
}
