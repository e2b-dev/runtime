package storage

// Integration test for the Azure Blob storage backend, running against a
// per-test Azurite container (the official Azure Storage emulator) — same
// pattern as the RustFS-backed S3 tests in storage_testcontainers_test.go
// (Docker required, torn down via t.Cleanup).

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/streaming"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const azuriteImage = "mcr.microsoft.com/azure-storage/azurite:3.35.0"

// azuriteAccountKey is Azurite's well-known dev account key (public, not a
// secret — it only ever authenticates against the local emulator).
const azuriteAccountKey = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="

// startAzuriteBackend starts a per-test Azurite container and returns a
// connection string for its blob endpoint.
func startAzuriteBackend(t *testing.T) string {
	t.Helper()

	container, err := testcontainers.GenericContainer(t.Context(), testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image: azuriteImage,
			// --skipApiVersionCheck: the pinned azblob SDK negotiates a service
			// API version newer than the emulator's validation list; Azurite
			// documents this flag for exactly that case.
			Cmd:          []string{"azurite-blob", "--blobHost", "0.0.0.0", "--blobPort", "10000", "--skipApiVersionCheck"},
			ExposedPorts: []string{"10000/tcp"},
			WaitingFor:   wait.ForListeningPort("10000/tcp"),
		},
		Started: true,
	})
	require.NoError(t, err, "start azurite container")

	t.Cleanup(func() {
		if err := container.Terminate(context.WithoutCancel(t.Context())); err != nil {
			t.Logf("cleanup: failed to terminate azurite container: %v", err)
		}
	})

	host, err := container.Host(t.Context())
	require.NoError(t, err)
	port, err := container.MappedPort(t.Context(), "10000")
	require.NoError(t, err)

	return fmt.Sprintf(
		"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=%s;BlobEndpoint=http://%s:%s/devstoreaccount1;",
		azuriteAccountKey, host, port.Port(),
	)
}

//nolint:paralleltest // t.Setenv
func TestAzureIntegration(t *testing.T) {
	connectionString := startAzuriteBackend(t)
	t.Setenv("AZURE_STORAGE_CONNECTION_STRING", connectionString)

	ctx := t.Context()

	// Container names must be 3-63 lowercase alphanumeric/hyphen characters.
	containerName := fmt.Sprintf("e2b-it-%d", time.Now().UnixNano())

	// Create the container with a raw SDK client; the provider under test
	// assumes the container already exists.
	adminClient, err := azblob.NewClientFromConnectionString(connectionString, nil)
	require.NoError(t, err)

	_, err = adminClient.CreateContainer(ctx, containerName, nil)
	require.NoError(t, err, "failed to create test container %q", containerName)
	t.Cleanup(func() {
		_, err := adminClient.DeleteContainer(context.WithoutCancel(t.Context()), containerName, nil)
		if err != nil && !bloberror.HasCode(err, bloberror.ContainerNotFound) {
			t.Logf("failed to delete test container %q: %v", containerName, err)
		}
	})

	// Build the provider through the public entry points: URL parse + factory.
	spec, err := ParseStorageURL(fmt.Sprintf("azblob://%s", containerName))
	require.NoError(t, err)
	require.Equal(t, AzureStorageProvider, spec.Provider)

	provider, err := NewProvider(ctx, spec)
	require.NoError(t, err)
	require.IsType(t, (*azureStorage)(nil), provider)

	t.Run("PutExistsWriteToRoundTrip", func(t *testing.T) {
		blob, err := provider.OpenBlob(ctx, "round-trip/blob.bin")
		require.NoError(t, err)

		exists, err := blob.Exists(ctx)
		require.NoError(t, err)
		assert.False(t, exists, "blob must not exist before Put")

		content := []byte("hello from the azure integration test \x00\x01\x02")
		require.NoError(t, blob.Put(ctx, content))

		exists, err = blob.Exists(ctx)
		require.NoError(t, err)
		assert.True(t, exists, "blob must exist after Put")

		var buf bytes.Buffer
		n, err := blob.WriteTo(ctx, &buf)
		require.NoError(t, err)
		assert.Equal(t, int64(len(content)), n)
		assert.Equal(t, content, buf.Bytes())
	})

	t.Run("MetadataRoundTrip", func(t *testing.T) {
		blob, err := provider.OpenBlob(ctx, "metadata/blob.bin")
		require.NoError(t, err)

		// ObjectMetadataSoftDeleted ("storage-index-soft-deleted") exercises
		// the hyphen -> "__" encoding against a real server, which also
		// case-normalizes metadata keys. ObjectMetadataTeamID ("team_id")
		// checks that a single pre-existing underscore survives decoding.
		metadata := ObjectMetadata{
			ObjectMetadataSoftDeleted: "reclaim:action-123",
			ObjectMetadataTeamID:      "team-42",
		}
		require.NoError(t, blob.Put(ctx, []byte("with metadata"), WithMetadata(metadata)))

		got, err := BlobCustomMetadata(ctx, blob)
		require.NoError(t, err)
		assert.Equal(t, metadata, got)
	})

	t.Run("StoreFileRangeReads", func(t *testing.T) {
		// 25 MB > 2x the 10 MB azureUploadBlockSize, forcing a staged
		// multi-block upload (Put Block + Put Block List) rather than a single
		// Put Blob, and giving us two block boundaries to read across.
		const fileSize = 25 * 1024 * 1024
		require.Greater(t, fileSize, 2*azureUploadBlockSize, "file must span multiple upload blocks")

		content := make([]byte, fileSize)
		_, err := rand.New(rand.NewSource(42)).Read(content)
		require.NoError(t, err)

		localPath := filepath.Join(t.TempDir(), "seekable.bin")
		require.NoError(t, os.WriteFile(localPath, content, 0o644))

		seekable, err := provider.OpenSeekable(ctx, "seekable/blob.bin")
		require.NoError(t, err)

		_, _, err = seekable.StoreFile(ctx, localPath)
		require.NoError(t, err)

		size, err := seekable.Size(ctx)
		require.NoError(t, err)
		require.Equal(t, int64(fileSize), size)

		ranges := []struct {
			name string
			off  int64
			len  int64
		}{
			{name: "first byte", off: 0, len: 1},
			{name: "last byte", off: fileSize - 1, len: 1},
			{name: "spanning first block boundary", off: azureUploadBlockSize - 64, len: 128},
			{name: "spanning second block boundary", off: 2*azureUploadBlockSize - 1000, len: 2000},
			{name: "mid-block chunk", off: 5 * 1024 * 1024, len: 256 * 1024},
		}

		for _, r := range ranges {
			t.Run(r.name, func(t *testing.T) {
				reader, source, err := seekable.OpenRangeReader(ctx, r.off, r.len, nil)
				require.NoError(t, err)
				assert.Equal(t, SourceAzure, source)

				got, err := io.ReadAll(reader)
				require.NoError(t, err)

				_, err = reader.Close(ctx)
				require.NoError(t, err)

				assert.Equal(t, content[r.off:r.off+r.len], got, "range %d+%d must match the source file", r.off, r.len)
			})
		}
	})

	t.Run("StoreFileCompressedRoundTrip", func(t *testing.T) {
		// Exercises azurePartUploader (Put Block / Put Block List via
		// storeFileCompressed) and the compressed read path (frame lookup +
		// decompression over a range reader).
		const fileSize = 8 * 1024 * 1024

		content := make([]byte, fileSize)
		_, err := rand.New(rand.NewSource(7)).Read(content)
		require.NoError(t, err)
		// Zero a stretch so the file actually compresses.
		copy(content[1024*1024:5*1024*1024], make([]byte, 4*1024*1024))

		localPath := filepath.Join(t.TempDir(), "compressed.bin")
		require.NoError(t, os.WriteFile(localPath, content, 0o644))

		seekable, err := provider.OpenSeekable(ctx, "seekable/compressed.bin")
		require.NoError(t, err)

		cfg := CompressConfig{
			Enabled:            true,
			Type:               CompressionLZ4.String(),
			EncoderConcurrency: 1,
			FrameEncodeWorkers: 2,
			FrameSizeKB:        512,
			MinPartSizeMB:      1,
		}
		fullTable, _, err := seekable.StoreFile(ctx, localPath, WithCompressConfig(cfg))
		require.NoError(t, err)
		require.NotNil(t, fullTable)

		frameTable := fullTable.Table()

		// OpenRangeReader requires frame-aligned offsets on a compressed
		// object (see LocateCompressed); align each probe via
		// LocateUncompressed, the same dance the read path does.
		probes := []struct {
			name string
			off  int64
		}{
			{name: "first frame", off: 0},
			{name: "zeroed stretch", off: 2 * 1024 * 1024},
			{name: "tail", off: fileSize - 4096},
		}

		for _, p := range probes {
			t.Run(p.name, func(t *testing.T) {
				frame, err := frameTable.LocateUncompressed(p.off)
				require.NoError(t, err)

				reader, source, err := seekable.OpenRangeReader(ctx, frame.Offset, int64(frame.Length), frameTable)
				require.NoError(t, err)
				assert.Equal(t, SourceAzure, source)

				got, err := io.ReadAll(reader)
				require.NoError(t, err)

				_, err = reader.Close(ctx)
				require.NoError(t, err)

				assert.Equal(t, content[frame.Offset:frame.Offset+int64(frame.Length)], got, "frame at %d must match the source file", p.off)
			})
		}
	})

	t.Run("StoreFileCompressedEmpty", func(t *testing.T) {
		// Zero-byte input makes compressStream emit one empty part (S3 and the
		// GCS XML API reject zero-part completes). Azure is the mirror image:
		// Put Block rejects an empty block but an empty block list is a legal
		// empty blob, so the uploader must drop the part instead of staging it.
		localPath := filepath.Join(t.TempDir(), "empty.bin")
		require.NoError(t, os.WriteFile(localPath, nil, 0o644))

		seekable, err := provider.OpenSeekable(ctx, "seekable/empty.bin")
		require.NoError(t, err)

		cfg := CompressConfig{
			Enabled:            true,
			Type:               CompressionLZ4.String(),
			EncoderConcurrency: 1,
			FrameEncodeWorkers: 1,
			FrameSizeKB:        512,
			MinPartSizeMB:      1,
		}
		_, _, err = seekable.StoreFile(ctx, localPath, WithCompressConfig(cfg))
		require.NoError(t, err)

		size, err := seekable.Size(ctx)
		require.NoError(t, err)
		assert.Zero(t, size)
	})

	t.Run("RangeReaderZeroLength", func(t *testing.T) {
		// In azblob a Count of 0 means CountToEnd; the backend must reject it
		// instead of silently returning the whole blob tail.
		seekable, err := provider.OpenSeekable(ctx, "seekable/blob.bin")
		require.NoError(t, err)

		reader, _, err := seekable.OpenRangeReader(ctx, 0, 0, nil)
		require.ErrorContains(t, err, "invalid range length")
		assert.Nil(t, reader)
	})

	t.Run("DeleteObjectsWithPrefix", func(t *testing.T) {
		putBlob := func(path string) {
			t.Helper()
			blob, err := provider.OpenBlob(ctx, path)
			require.NoError(t, err)
			require.NoError(t, blob.Put(ctx, []byte("delete-me")))
		}

		var doomed, kept []string
		for i := range 7 {
			doomed = append(doomed, fmt.Sprintf("prefix-del/obj-%d", i))
		}
		for i := range 2 {
			kept = append(kept, fmt.Sprintf("prefix-keep/obj-%d", i))
		}
		for _, path := range slices.Concat(doomed, kept) {
			putBlob(path)
		}

		require.NoError(t, provider.DeleteObjectsWithPrefix(ctx, "prefix-del"))

		for _, path := range doomed {
			blob, err := provider.OpenBlob(ctx, path)
			require.NoError(t, err)
			exists, err := blob.Exists(ctx)
			require.NoError(t, err)
			assert.False(t, exists, "blob %q must be deleted", path)
		}
		for _, path := range kept {
			blob, err := provider.OpenBlob(ctx, path)
			require.NoError(t, err)
			exists, err := blob.Exists(ctx)
			require.NoError(t, err)
			assert.True(t, exists, "sibling blob %q must survive", path)
		}

		// An empty prefix would delete the entire container; it must error out.
		require.ErrorIs(t, provider.DeleteObjectsWithPrefix(ctx, ""), errInvalidObjectPath)
	})

	t.Run("UploadSignedURLRequiresTheReturnedHeaders", func(t *testing.T) {
		path := "signed/upload.bin"
		body := []byte("signed-upload-body")

		upload, err := provider.UploadSignedURL(ctx, path, time.Hour)
		require.NoError(t, err)
		require.Equal(t, map[string]string{"x-ms-blob-type": "BlockBlob"}, upload.Headers)

		// Azurite rejects the header-less PUT with a bare 400 where real Azure names MissingRequiredHeader.
		status, _, err := putSignedURL(ctx, t, upload.URL, nil, body)
		require.NoError(t, err)
		assert.Equal(t, http.StatusBadRequest, status)

		status, responseBody, err := putSignedURL(ctx, t, upload.URL, upload.Headers, body)
		require.NoError(t, err)
		require.Equal(t, http.StatusCreated, status, responseBody)

		object, err := provider.OpenBlob(ctx, path)
		require.NoError(t, err)
		var read bytes.Buffer
		_, err = object.WriteTo(ctx, &read)
		require.NoError(t, err)
		assert.Equal(t, body, read.Bytes())
	})

	t.Run("DeleteNonexistentIsIdempotent", func(t *testing.T) {
		object, err := provider.OpenSeekable(ctx, "never/created.bin")
		require.NoError(t, err)

		deleter, ok := object.(interface {
			Delete(ctx context.Context) error
		})
		require.True(t, ok, "azure seekable must support Delete")
		assert.NoError(t, deleter.Delete(ctx), "deleting a missing blob must succeed (S3 DeleteObject semantics)")
	})

	t.Run("ListAndDeleteOneBuild", func(t *testing.T) {
		store, ok := provider.(*azureStorage)
		require.True(t, ok)

		build := uuid.New()
		dir := build.String() + "/"
		writeAzureBuild(ctx, t, store, build)
		// Without the delete's snapshot option a blob that has a snapshot cannot be deleted.
		_, err := store.container.NewBlobClient(dir+"memfile.header").CreateSnapshot(ctx, nil)
		require.NoError(t, err)

		// A list or a delete bounded by the ID alone, without its closing slash,
		// would reach the first of these.
		untouched := []string{build.String() + "-x/memfile", uuid.NewString() + "/memfile"}
		for _, path := range untouched {
			blob, err := provider.OpenBlob(ctx, path)
			require.NoError(t, err)
			require.NoError(t, blob.Put(ctx, []byte("keep-me")))
		}

		// The emulator lists an unfinished upload as a complete file, so
		// Unfinished is asserted on the fake server only.
		objects, err := store.ListBuild(ctx, build)
		require.NoError(t, err)
		names := make([]string, len(objects))
		for i, object := range objects {
			names[i] = object.Name
			if object.Name == dir+azureTestUnfinished {
				assert.Empty(t, object.Metadata)
			} else {
				assert.Equal(t, azureTestLabels, object.Metadata, object.Name)
			}
		}
		assert.ElementsMatch(t, []string{
			dir + "memfile", dir + "memfile.header", dir + "memfile.header", dir + azureTestUnfinished,
		}, names)

		require.NoError(t, deleteAzureBuild(ctx, t, store, build, "gone", true))

		for _, name := range []string{dir + "memfile", dir + "memfile.header", dir + azureTestUnfinished} {
			kept, err := store.DeleteBuildObject(ctx, build, name)
			require.NoError(t, err, "a second delete of %q", name)
			assert.False(t, kept, "a second delete of %q", name)
		}

		for _, path := range untouched {
			blob, err := provider.OpenBlob(ctx, path)
			require.NoError(t, err)
			exists, err := blob.Exists(ctx)
			require.NoError(t, err)
			assert.True(t, exists, "blob %q must survive", path)
		}

		neverWritten, err := store.ListBuild(ctx, uuid.New())
		require.NoError(t, err)
		assert.Empty(t, neverWritten)
	})

	// deleteAzureBuild is also the delete step of TestAzureBuildDeleteOnARealAccount.
	t.Run("DeleteAzureBuildRefusesWhatTheTestsDidNotWrite", func(t *testing.T) {
		store, ok := provider.(*azureStorage)
		require.True(t, ok)

		for name, tc := range map[string]struct {
			// The labels of one more file in the folder; nil adds none.
			foreign  ObjectMetadata
			emulator bool
			refused  string
		}{
			"a file without the marker":             {foreign: ObjectMetadata{}, emulator: true, refused: "/snapfile"},
			"a file whose marker has another value": {foreign: ObjectMetadata{azureTestMarker: "false"}, emulator: true, refused: "/snapfile"},
			// The emulator lists the upload that was never completed as a
			// complete blob. A real account must refuse such a blob.
			"a complete blob under the name of the upload that was never completed": {refused: "/" + azureTestUnfinished},
		} {
			t.Run(name, func(t *testing.T) {
				build := uuid.New()
				writeAzureBuild(ctx, t, store, build)
				if tc.foreign != nil {
					blob, err := provider.OpenBlob(ctx, build.String()+"/snapfile")
					require.NoError(t, err)
					require.NoError(t, blob.Put(ctx, []byte("keep-me"), WithMetadata(tc.foreign)))
				}

				before, err := store.ListBuild(ctx, build)
				require.NoError(t, err)

				require.ErrorContains(t, deleteAzureBuild(ctx, t, store, build, "gone", tc.emulator), tc.refused)

				after, err := store.ListBuild(ctx, build)
				require.NoError(t, err)
				assert.Equal(t, before, after, "a refused folder must lose nothing")
			})
		}
	})
}

// A missing container must NOT look like a missing object. Mapping ContainerNotFound to
// ErrObjectNotExist makes a misconfigured cluster indistinguishable from empty storage:
// the orchestrator reads "no snapshot" and starts fresh instead of failing, so a typo in
// the container name looks like normal operation. AWS surfaces NoSuchBucket and GCP
// ErrBucketNotExist for the same reason.
//
//nolint:paralleltest // t.Setenv
func TestAzureIntegrationMissingContainerIsNotObjectNotExist(t *testing.T) {
	connectionString := startAzuriteBackend(t)
	t.Setenv("AZURE_STORAGE_CONNECTION_STRING", connectionString)

	ctx := t.Context()

	// Deliberately never created.
	spec, err := ParseStorageURL(fmt.Sprintf("azblob://e2b-absent-%d", time.Now().UnixNano()))
	require.NoError(t, err)

	provider, err := NewProvider(ctx, spec)
	require.NoError(t, err, "construction must not probe the container")

	blob, err := provider.OpenBlob(ctx, "some/blob")
	require.NoError(t, err)

	// The sharpest case: Exists must not answer "no, and that is fine".
	t.Run("Exists", func(t *testing.T) {
		_, err := blob.Exists(ctx)
		require.Error(t, err, "a missing container must be an error, not a confident false")
		assert.NotErrorIs(t, err, ErrObjectNotExist)
	})

	t.Run("WriteTo", func(t *testing.T) {
		_, err := blob.WriteTo(ctx, io.Discard)
		require.Error(t, err)
		assert.NotErrorIs(t, err, ErrObjectNotExist)
	})

	t.Run("Size", func(t *testing.T) {
		seekable, err := provider.OpenSeekable(ctx, "some/blob")
		require.NoError(t, err)

		_, err = seekable.Size(ctx)
		require.Error(t, err)
		assert.NotErrorIs(t, err, ErrObjectNotExist)
	})

	store, ok := provider.(BuildDeleter)
	require.True(t, ok)
	build := uuid.New()

	t.Run("ListBuild", func(t *testing.T) {
		objects, err := store.ListBuild(ctx, build)
		require.Truef(t, bloberror.HasCode(err, bloberror.ContainerNotFound), "a missing container must not list as an empty folder, got %v", err)
		assert.Nil(t, objects)
	})

	t.Run("DeleteBuildObject", func(t *testing.T) {
		kept, err := store.DeleteBuildObject(ctx, build, build.String()+"/memfile")
		require.Truef(t, bloberror.HasCode(err, bloberror.ContainerNotFound), "a missing container must not read as a blob that is already gone, got %v", err)
		assert.False(t, kept)
	})
}

const (
	// azureTestMarker is the label by which deleteAzureBuild knows a file that
	// writeAzureBuild wrote.
	azureTestMarker = "written_by_storage_test"
	// azureTestUnfinished names the upload that is never completed: uncommitted
	// blocks carry no labels, so its name is its marker.
	azureTestUnfinished = "storage-test-unfinished-upload"
)

// azureTestLabels are the labels a pause writes on the files of its snapshot,
// and the marker.
var azureTestLabels = ObjectMetadata{
	ObjectMetadataTeamID:      "5a1c3f0e-7d42-4b8a-9c6e-2f1d0b3a4c5d",
	ObjectMetadataTemplateID:  "storage-test-template",
	ObjectMetadataBuildOrigin: string(ObjectOriginPause),
	azureTestMarker:           "true",
}

// stageAzureBlock stages one block under name and leaves it uncommitted.
func stageAzureBlock(ctx context.Context, t *testing.T, store *azureStorage, name string, block int) string {
	t.Helper()

	id := base64.StdEncoding.EncodeToString(fmt.Appendf(nil, "block-%04d", block))
	_, err := store.container.NewBlockBlobClient(name).StageBlock(ctx, id, streaming.NopCloser(strings.NewReader("staged")), nil)
	require.NoError(t, err)

	return id
}

// writeAzureBuild puts a snapshot's folder under buildID: a labelled small
// file, a labelled file committed from one block with a second block staged
// after the commit, and an upload that was never completed.
func writeAzureBuild(ctx context.Context, t *testing.T, store *azureStorage, buildID uuid.UUID) {
	t.Helper()

	dir := buildID.String() + "/"

	header, err := store.OpenBlob(ctx, dir+"memfile.header")
	require.NoError(t, err)
	require.NoError(t, header.Put(ctx, []byte("header"), WithMetadata(azureTestLabels)))

	labels, err := encodeAzureMetadata(azureTestLabels)
	require.NoError(t, err)
	committed := stageAzureBlock(ctx, t, store, dir+"memfile", 1)
	_, err = store.container.NewBlockBlobClient(dir+"memfile").CommitBlockList(ctx, []string{committed}, &blockblob.CommitBlockListOptions{Metadata: labels})
	require.NoError(t, err)
	stageAzureBlock(ctx, t, store, dir+"memfile", 2)

	stageAzureBlock(ctx, t, store, dir+azureTestUnfinished, 1)
}

// deleteAzureBuild empties one build's folder the way BuildDeleter is meant to
// be used: list, one delete per listed name, list. It deletes nothing and
// returns an error when the first list holds an entry that these tests did
// not write: a mistyped build ID must not delete someone's files. Their own
// entries carry the marker with its exact value, or are their upload that was
// never completed; emulator says that storage lists that upload as a complete
// blob, which only the emulator does. It logs
// every entry and every delete's answer, and checks them against expect:
//   - "gone": the first list shows entries and none is kept, every delete is
//     final and the second list is empty.
//   - "kept": no delete fails, and a kept copy shows in the first list, in a
//     delete's answer or in the second list. A second delete of a blob that
//     storage kept is answered as final.
//   - "report": nothing is checked.
func deleteAzureBuild(ctx context.Context, t *testing.T, store BuildDeleter, buildID uuid.UUID, expect string, emulator bool) error {
	t.Helper()

	list := func(when string) []BuildObject {
		objects, err := store.ListBuild(ctx, buildID)
		require.NoError(t, err, "the %s list", when)
		t.Logf("the %s list: %d entries", when, len(objects))
		for _, object := range objects {
			t.Logf("  %s kept=%t unfinished=%t labels=%v", object.Name, object.Kept, object.Unfinished, object.Metadata)
		}

		return objects
	}
	isKept := func(object BuildObject) bool { return object.Kept }

	first := list("first")
	for _, object := range first {
		ownUnfinished := object.Name == buildID.String()+"/"+azureTestUnfinished && (object.Unfinished || emulator)
		if object.Metadata[azureTestMarker] != azureTestLabels[azureTestMarker] && !ownUnfinished {
			return fmt.Errorf("%s was not written by these tests: nothing is deleted", object.Name)
		}
	}
	// A folder that lists empty, as under a mistyped build ID, shows nothing of a delete.
	if expect == "gone" {
		require.NotEmpty(t, first, "the folder lists empty before any delete")
	}
	// A kept copy cannot be removed by name, so nothing is deleted.
	if slices.ContainsFunc(first, isKept) {
		require.NotEqual(t, "gone", expect, "the first list shows a kept copy")

		return nil
	}

	var tried []string
	for _, object := range first {
		// A snapshot of a blob is listed under the blob's name and goes with it.
		if slices.Contains(tried, object.Name) {
			continue
		}
		tried = append(tried, object.Name)

		kept, err := store.DeleteBuildObject(ctx, buildID, object.Name)
		t.Logf("delete %s: kept=%t err=%v", object.Name, kept, err)
		if expect != "report" {
			require.NoError(t, err)
		}
		if expect == "gone" {
			require.False(t, kept, "the delete of %s was not final", object.Name)
		}
		// Storage keeps what is deleted from it now, so nothing more is deleted.
		if kept {
			// It no longer finds the blob it has just kept: a second delete
			// of the name is answered as final, which is why only a list
			// shows what is kept.
			again, err := store.DeleteBuildObject(ctx, buildID, object.Name)
			t.Logf("delete %s again: kept=%t err=%v", object.Name, again, err)
			if expect == "kept" {
				require.NoError(t, err)
				require.False(t, again, "a second delete of %s, which storage kept, was not answered as final", object.Name)
			}

			after := list("next")
			if expect == "kept" {
				require.True(t, slices.ContainsFunc(after, isKept), "a delete was answered as kept and the list shows no kept copy")
			}

			return nil
		}
	}

	second := list("second")
	switch expect {
	case "gone":
		require.Empty(t, second)
	case "kept":
		require.True(t, slices.ContainsFunc(second, isKept), "neither list and no delete showed a kept copy")
	}

	return nil
}

// TestAzureBuildDeleteOnARealAccount runs against a real storage account,
// which the emulator cannot stand in for: it keeps nothing that is deleted
// and lists an unfinished upload as a complete file. The provider is built as
// on a node, from AZURE_STORAGE_ACCOUNT_NAME and the default credential:
//
//	E2B_LIVE_AZURE_CONTAINER=<container> E2B_LIVE_AZURE_STEP=<step> \
//	  E2B_LIVE_AZURE_EXPECT=<expectation> E2B_LIVE_AZURE_BUILD_ID=<build id> \
//	  go test -count=1 ./pkg/storage -run TestAzureBuildDeleteOnARealAccount -v
//
// Without -count=1 Go answers a repeated step from its test cache and sends
// nothing. The step is one of:
//   - write: put a folder under a new build ID and log the ID.
//   - write-unfinished: the same, with a folder that holds only an unfinished upload.
//   - delete: run deleteAzureBuild on the folder of E2B_LIVE_AZURE_BUILD_ID
//     with the expectation "gone", "kept" or "report". A folder that holds a
//     file that no write step wrote is refused, and nothing is deleted.
//   - both: write a folder and run deleteAzureBuild on it.
func TestAzureBuildDeleteOnARealAccount(t *testing.T) {
	t.Parallel()

	containerName := os.Getenv("E2B_LIVE_AZURE_CONTAINER")
	if containerName == "" {
		t.Skip("E2B_LIVE_AZURE_CONTAINER not set, skipping the test against a real storage account")
	}

	ctx := t.Context()
	store, err := newAzureStorage(ctx, containerName, nil)
	require.NoError(t, err)
	// A key or a connection string in the environment would show what another
	// identity may do, not the node's.
	require.True(t, store.canDelegate, "unset AZURE_STORAGE_CONNECTION_STRING and AZURE_STORAGE_ACCOUNT_KEY")

	step, expect := os.Getenv("E2B_LIVE_AZURE_STEP"), os.Getenv("E2B_LIVE_AZURE_EXPECT")
	deletes := step == "delete" || step == "both"
	if deletes {
		require.Contains(t, []string{"gone", "kept", "report"}, expect, "E2B_LIVE_AZURE_EXPECT")
	}

	buildID := uuid.New()
	switch step {
	case "write", "both":
		writeAzureBuild(ctx, t, store, buildID)
	case "write-unfinished":
		stageAzureBlock(ctx, t, store, buildID.String()+"/"+azureTestUnfinished, 1)
	case "delete":
		buildID, err = uuid.Parse(os.Getenv("E2B_LIVE_AZURE_BUILD_ID"))
		require.NoError(t, err, "E2B_LIVE_AZURE_BUILD_ID")
	default:
		require.Failf(t, "unknown E2B_LIVE_AZURE_STEP", "%q is not write, write-unfinished, delete or both", step)
	}
	t.Logf("build id: %s", buildID)

	if deletes {
		require.NoError(t, deleteAzureBuild(ctx, t, store, buildID, expect, false))
	}
}

// putSignedURL PUTs body to a signed upload URL with exactly the given headers.
func putSignedURL(ctx context.Context, t *testing.T, url string, headers map[string]string, body []byte) (int, string, error) {
	t.Helper()

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, bytes.NewReader(body))
	if err != nil {
		return 0, "", err
	}

	req.ContentLength = int64(len(body))
	for name, value := range headers {
		req.Header.Set(name, value)
	}

	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer res.Body.Close()

	responseBody, err := io.ReadAll(res.Body)
	if err != nil {
		return 0, "", err
	}

	return res.StatusCode, string(responseBody), nil
}
