package metadata

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
)

// PrefetchEntriesToMapping converts a slice of PrefetchBlockEntry to MemoryPrefetchMapping.
// Entries are sorted by access order. Returns nil if empty.
func PrefetchEntriesToMapping(entries []block.PrefetchBlockEntry, blockSize int64) *MemoryPrefetchMapping {
	if len(entries) == 0 {
		return nil
	}

	// Sort by access order
	slices.SortFunc(entries, func(a, b block.PrefetchBlockEntry) int {
		if a.Order < b.Order {
			return -1
		}
		if a.Order > b.Order {
			return 1
		}

		return 0
	})

	orderedIndices := make([]uint64, len(entries))
	accessTypes := make([]AccessType, len(entries))
	for i, entry := range entries {
		orderedIndices[i] = entry.Index
		accessTypes[i] = AccessTypeFromBlock(entry.AccessType)
	}

	return &MemoryPrefetchMapping{
		Indices:     orderedIndices,
		AccessTypes: accessTypes,
		BlockSize:   blockSize,
	}
}

// UploadMetadata uploads the template metadata to storage. objectMetadata
// is attached to the object; pass nil to skip.
func UploadMetadata(ctx context.Context, persistence storage.StorageProvider, t Template, objectMetadata storage.ObjectMetadata) error {
	ctx, span := tracer.Start(ctx, "upload-metadata")
	defer span.End()

	// A build's files are stored under the canonical form of its ID, which is
	// how its own upload wrote them, whatever spelling the metadata carries.
	buildID := t.Template.BuildID
	if id, err := uuid.Parse(buildID); err == nil {
		buildID = id.String()
	}
	metadataPath := storage.Paths{BuildID: buildID}.Metadata()

	object, err := persistence.OpenBlob(ctx, metadataPath)
	if err != nil {
		return fmt.Errorf("failed to open metadata object: %w", err)
	}

	metaBytes, err := json.Marshal(t)
	if err != nil {
		return fmt.Errorf("failed to serialize metadata: %w", err)
	}

	// Every caller rewrites the object its build's own upload already wrote.
	opts := []storage.PutOption{storage.WithOverwrite()}
	if len(objectMetadata) > 0 {
		opts = append(opts, storage.WithMetadata(objectMetadata))
	}

	err = object.Put(ctx, metaBytes, opts...)
	if err != nil {
		return fmt.Errorf("failed to write metadata: %w", err)
	}

	return nil
}
