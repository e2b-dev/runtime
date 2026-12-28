package storage

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
)

func TestAzureCreateFrom(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, operation string
		size            int
	}{
		{"single", "", 32},
		{"multiblock", "blocklist", azureUploadBlockSize + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var commits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if r.URL.Query().Get("comp") == "block" {
					w.WriteHeader(http.StatusCreated)

					return
				}
				assert.Equal(t, "/custom-container/object", r.URL.Path)
				assert.Equal(t, tc.operation, r.URL.Query().Get("comp"))
				assert.Equal(t, "*", r.Header.Get("If-None-Match"))
				assert.Equal(t, "42", r.Header.Get("X-Ms-Meta-Source__generation"))
				if commits.Add(1) > 1 {
					w.Header().Set("X-Ms-Error-Code", "ConditionNotMet")
					w.WriteHeader(http.StatusPreconditionFailed)

					return
				}
				w.WriteHeader(http.StatusCreated)
			}))
			defer server.Close()
			client, err := container.NewClientWithNoCredential(server.URL+"/custom-container", nil)
			require.NoError(t, err)
			store := &azureStorage{container: client}
			obj, err := store.OpenBlob(t.Context(), "object")
			require.NoError(t, err)
			dst, ok := obj.(CreateOnlyBlob)
			require.True(t, ok)
			data := make([]byte, tc.size)
			meta := ObjectMetadata{"source-generation": "42"}
			interrupted := io.MultiReader(bytes.NewReader(data), iotest.ErrReader(io.ErrUnexpectedEOF))
			require.ErrorIs(t, dst.CreateFrom(t.Context(), interrupted, meta), io.ErrUnexpectedEOF)
			require.Zero(t, commits.Load())
			require.NoError(t, dst.CreateFrom(t.Context(), bytes.NewReader(data), meta))
			require.Error(t, dst.CreateFrom(t.Context(), bytes.NewReader(data), meta))
			require.Equal(t, int32(2), commits.Load())
		})
	}
}

func TestAzureMetadataRoundTrip(t *testing.T) {
	t.Parallel()

	// Every metadata key the storage index defines, not a sample: the encoding is
	// key-shape-dependent (hyphens become double underscores), so a key that was never
	// round-tripped here is a key whose encoding is unverified.
	metadata := ObjectMetadata{
		ObjectMetadataTeamID:           "team-1",
		ObjectMetadataTemplateID:       "template-1",
		ObjectMetadataBuildOrigin:      string(ObjectOriginPause),
		ObjectMetadataSoftDeleted:      "reason:action-1",
		ObjectMetadataLogicalSize:      "1024",
		ObjectMetadataUncompressedSize: "2048",
		ObjectMetadataMappedSize:       "4096",
		ObjectMetadataDiffSize:         "512",
	}

	encoded, err := encodeAzureMetadata(metadata)
	require.NoError(t, err)

	// Hyphenated keys must be encoded to valid C# identifiers.
	for key := range encoded {
		assert.NotContains(t, key, "-")
	}

	assert.Equal(t, metadata, decodeAzureMetadata(encoded))
}

func TestAzureMetadataUnsafeKeyIsRejected(t *testing.T) {
	t.Parallel()

	// Unsafe keys used to be logged and dropped, completing the write with the metadata
	// silently missing. Refusing is the only behaviour a reader can reason about.
	for _, key := range []string{"a__b", "a_-b", "a-_b", "TeamID"} {
		t.Run(key, func(t *testing.T) {
			t.Parallel()

			_, err := encodeAzureMetadata(ObjectMetadata{key: "v"})
			require.Error(t, err)
		})
	}
}

func TestAzureMetadataDecodeIsCaseInsensitive(t *testing.T) {
	t.Parallel()

	// Azure returns metadata keys case-normalized (e.g. first letter upper).
	value := "team-1"
	decoded := decodeAzureMetadata(map[string]*string{"Team_id": &value})

	assert.Equal(t, ObjectMetadata{ObjectMetadataTeamID: value}, decoded)
}

func TestAzureMetadataEmpty(t *testing.T) {
	t.Parallel()

	encoded, err := encodeAzureMetadata(nil)
	require.NoError(t, err)
	assert.Nil(t, encoded)
	assert.Nil(t, decodeAzureMetadata(nil))
}

func TestAzureMetadataKeyUnsafe(t *testing.T) {
	t.Parallel()

	// Every key that survives encode+decode unchanged must be accepted, and
	// every key whose encoding is ambiguous must be rejected: "a_-b" and "a-_b"
	// both encode to "a___b", so neither can round-trip; an uppercase key is
	// case-normalized by Azure and lowercased on decode, so it reads back as a
	// different key.
	safe := []string{
		ObjectMetadataTeamID, ObjectMetadataTemplateID, ObjectMetadataBuildOrigin,
		ObjectMetadataSoftDeleted, ObjectMetadataLogicalSize,
		"plain", "with-hyphen", "with_underscore", "a-b_c",
	}
	for _, key := range safe {
		assert.False(t, azureMetadataKeyUnsafe(key), "key %q must be storable", key)

		encoded, err := encodeAzureMetadata(ObjectMetadata{key: "v"})
		require.NoError(t, err)
		assert.Equal(t, ObjectMetadata{key: "v"}, decodeAzureMetadata(encoded), "key %q must round-trip", key)
	}

	for _, key := range []string{"a__b", "a_-b", "a-_b", "TeamID", "Upper-Case"} {
		assert.True(t, azureMetadataKeyUnsafe(key), "key %q must be rejected", key)

		_, err := encodeAzureMetadata(ObjectMetadata{key: "v"})
		require.Error(t, err, "key %q must fail the write, not be skipped", key)
	}
}

func TestAzurePartUploaderBlockIDsAreUploadScoped(t *testing.T) {
	t.Parallel()

	// Azure stages blocks in a per-blob namespace with no upload identity of its own, so
	// two uploaders writing the same path must not generate colliding block IDs -- one
	// commit could otherwise mix both bodies. Assert the ID itself, not just the nonce
	// field: dropping uploadID from blockID is exactly the regression that matters, and a
	// test that only compares uploadIDs stays green through it.
	a, err := newAzurePartUploader(nil, nil)
	require.NoError(t, err)
	b, err := newAzurePartUploader(nil, nil)
	require.NoError(t, err)

	require.NotEqual(t, a.uploadID, b.uploadID)
	require.Len(t, a.uploadID, 16)

	t.Run("same part index, different uploaders, different block IDs", func(t *testing.T) {
		t.Parallel()

		assert.NotEqual(t, a.blockID(1), b.blockID(1))
	})

	t.Run("block ID carries the uploader's nonce", func(t *testing.T) {
		t.Parallel()

		decoded, err := base64.StdEncoding.DecodeString(a.blockID(7))
		require.NoError(t, err)
		assert.Contains(t, string(decoded), a.uploadID)
		assert.NotContains(t, string(decoded), b.uploadID)
	})

	t.Run("part index still distinguishes blocks within one upload", func(t *testing.T) {
		t.Parallel()

		assert.NotEqual(t, a.blockID(1), a.blockID(2))
	})

	t.Run("all block IDs for a blob decode to the same length", func(t *testing.T) {
		t.Parallel()

		// Azure rejects a commit whose block IDs are not equal-length.
		first, err := base64.StdEncoding.DecodeString(a.blockID(1))
		require.NoError(t, err)

		for _, part := range []int{2, 99, 12345678} {
			other, err := base64.StdEncoding.DecodeString(a.blockID(part))
			require.NoError(t, err)
			assert.Len(t, other, len(first), "part %d changed the block-ID length", part)
		}
	})
}

func TestNewAzureStorageAcceptsKeylessConnectionString(t *testing.T) {
	// A SAS-only connection string (no AccountKey) works for everything except minting an upload SAS.
	t.Setenv("AZURE_STORAGE_CONNECTION_STRING",
		"BlobEndpoint=https://myaccount.blob.core.windows.net;SharedAccessSignature=sv=2022-11-02&ss=b&sig=fake")

	s, err := newAzureStorage(t.Context(), "fc-templates", nil)
	require.NoError(t, err)
	require.NotNil(t, s)
}

func TestNewAzureStorageAcceptsConnectionStringWithAccountKey(t *testing.T) {
	// The account-key shape stays accepted alongside the SAS one above.
	t.Setenv("AZURE_STORAGE_CONNECTION_STRING",
		"DefaultEndpointsProtocol=https;AccountName=myaccount;AccountKey=ZmFrZS1hY2NvdW50LWtleS1mb3ItdGVzdHMtb25seS1ub3QtYS1jcmVkZW50aWFs;EndpointSuffix=core.windows.net")

	s, err := newAzureStorage(t.Context(), "fc-templates", nil)
	require.NoError(t, err)
	require.NotNil(t, s)
}

func TestAzureUploadConcurrencyComesFromTheLimiter(t *testing.T) {
	t.Parallel()

	// A nil limiter reports the feature flag's fallback, which is deliberately not the
	// same as the 8 the provider once hardcoded: if the wiring is reverted to a constant,
	// this assertion fails. A host tuned down to bound memory must not still stage eight
	// 10 MB blocks per upload.
	o := &azureObject{limiter: nil}
	opts := o.uploadFileOptions(t.Context(), nil)

	require.NotNil(t, opts)
	assert.Equal(t, uint16(featureflags.StorageMaxUploadTasks.Fallback()), opts.Concurrency)
	assert.NotEqual(t, uint16(8), opts.Concurrency,
		"the fallback must differ from the old constant, or this test proves nothing")
	assert.Equal(t, int64(azureUploadBlockSize), opts.BlockSize)
}

func TestClampAzureUploadConcurrency(t *testing.T) {
	t.Parallel()

	// The limiter value is an operator-settable int; the SDK field is a uint16.
	// A negative throttle must degrade to the SDK default (0), not wrap to
	// 65535-way concurrency on the very host being tuned down.
	tests := []struct {
		name  string
		tasks int
		want  uint16
	}{
		{name: "negative degrades to SDK default", tasks: -1, want: 0},
		{name: "zero passes through", tasks: 0, want: 0},
		{name: "in-range passes through", tasks: 16, want: 16},
		{name: "uint16 max passes through", tasks: math.MaxUint16, want: math.MaxUint16},
		{name: "over uint16 max is clamped", tasks: math.MaxUint16 + 1, want: math.MaxUint16},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, clampAzureUploadConcurrency(tt.tasks))
		})
	}
}

func TestNewAzureStorageSigningCredential(t *testing.T) {
	t.Run("connection string with an account key can sign locally", func(t *testing.T) {
		t.Setenv("AZURE_STORAGE_CONNECTION_STRING",
			"DefaultEndpointsProtocol=https;AccountName=myaccount;AccountKey=ZmFrZS1hY2NvdW50LWtleS1mb3ItdGVzdHMtb25seS1ub3QtYS1jcmVkZW50aWFs;EndpointSuffix=core.windows.net")

		s, err := newAzureStorage(t.Context(), "fc-templates", nil)
		require.NoError(t, err)
		assert.NotNil(t, s.sharedKey)
		assert.False(t, s.canDelegate)

		upload, err := s.UploadSignedURL(t.Context(), "templates/abc/layer.tar", 30*time.Minute)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{"x-ms-blob-type": "BlockBlob"}, upload.Headers)
		assert.Contains(t, upload.URL, "sp=cw", "the SAS must grant exactly create+write")
	})

	t.Run("SAS-only connection string cannot sign", func(t *testing.T) {
		t.Setenv("AZURE_STORAGE_CONNECTION_STRING",
			"BlobEndpoint=https://myaccount.blob.core.windows.net;SharedAccessSignature=sv=2022-11-02&ss=b&sig=fake")

		s, err := newAzureStorage(t.Context(), "fc-templates", nil)
		require.NoError(t, err)
		assert.Nil(t, s.sharedKey)
		assert.False(t, s.canDelegate)

		_, err = s.UploadSignedURL(t.Context(), "templates/abc/layer.tar", 30*time.Minute)
		require.ErrorIs(t, err, ErrSignedUploadURLUnsupported)
	})

	t.Run("account name and key env pair signs locally", func(t *testing.T) {
		t.Setenv("AZURE_STORAGE_ACCOUNT_NAME", "myaccount")
		t.Setenv("AZURE_STORAGE_ACCOUNT_KEY", "ZmFrZS1hY2NvdW50LWtleS1mb3ItdGVzdHMtb25seS1ub3QtYS1jcmVkZW50aWFs")

		s, err := newAzureStorage(t.Context(), "fc-templates", nil)
		require.NoError(t, err)
		assert.NotNil(t, s.sharedKey)

		upload, err := s.UploadSignedURL(t.Context(), "templates/abc/layer.tar", 30*time.Minute)
		require.NoError(t, err)
		assert.True(t, strings.HasPrefix(upload.URL, "https://myaccount.blob.core.windows.net/"), upload.URL)
		assert.Contains(t, upload.URL, "spr=https", "a real account must only accept HTTPS")
	})
}

func TestParseConnectionStringSharedKey(t *testing.T) {
	t.Parallel()

	// Base64 keys end in '=' padding, so the value must be split on the first '=' only.
	const key = "ZmFrZS1hY2NvdW50LWtleS1mb3ItdGVzdHMtb25seS1ub3QtYS1jcmVk=="

	for _, tt := range []struct {
		name             string
		connectionString string
		wantName         string
		wantKey          string
		wantOK           bool
	}{
		{
			name:             "account key with base64 padding",
			connectionString: "DefaultEndpointsProtocol=https;AccountName=myaccount;AccountKey=" + key + ";EndpointSuffix=core.windows.net",
			wantName:         "myaccount",
			wantKey:          key,
			wantOK:           true,
		},
		{
			name:             "sas only",
			connectionString: "BlobEndpoint=https://myaccount.blob.core.windows.net;SharedAccessSignature=sv=2022-11-02&ss=b&sig=fake",
			wantOK:           false,
		},
		{
			name:             "account name without a key",
			connectionString: "AccountName=myaccount;SharedAccessSignature=sig=fake",
			wantName:         "myaccount",
			wantOK:           false,
		},
		{
			name:             "empty",
			connectionString: "",
			wantOK:           false,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			accountName, accountKey, ok := parseConnectionStringSharedKey(tt.connectionString)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.wantName, accountName)
			assert.Equal(t, tt.wantKey, accountKey)
		})
	}
}

// staticTokenCredential stands in for a managed identity — the pipeline demands a bearer token before it talks to the fake transport.
type staticTokenCredential struct{}

func (staticTokenCredential) GetToken(context.Context, policy.TokenRequestOptions) (azcore.AccessToken, error) {
	return azcore.AccessToken{Token: "fake-token", ExpiresOn: time.Now().Add(time.Hour)}, nil
}

// userDelegationKeyTransport answers Get User Delegation Key with a canned key and records the request, so its shape asserts without an AAD-backed account.
type userDelegationKeyTransport struct {
	query url.Values
	calls int
}

func (t *userDelegationKeyTransport) Do(req *http.Request) (*http.Response, error) {
	t.calls++
	t.query = req.URL.Query()

	// Azure's own documented example key value; it only ever signs in this test.
	body := `<?xml version="1.0" encoding="utf-8"?>
<UserDelegationKey>
  <SignedOid>11111111-1111-1111-1111-111111111111</SignedOid>
  <SignedTid>22222222-2222-2222-2222-222222222222</SignedTid>
  <SignedStart>2026-09-11T09:00:00Z</SignedStart>
  <SignedExpiry>2026-09-11T09:30:00Z</SignedExpiry>
  <SignedService>b</SignedService>
  <SignedVersion>2026-06-06</SignedVersion>
  <Value>ZmFrZS11c2VyLWRlbGVnYXRpb24ta2V5LWZvci10ZXN0cy1vbmx5</Value>
</UserDelegationKey>`

	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/xml"}},
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    req,
	}, nil
}

// Covers the managed-identity signing path; only the RBAC grant behind the key fetch cannot be exercised here.
func TestAzureUploadSignedURLSignsWithUserDelegation(t *testing.T) {
	t.Parallel()

	transport := &userDelegationKeyTransport{}
	client, err := azblob.NewClient("https://myaccount.blob.core.windows.net/", staticTokenCredential{},
		&azblob.ClientOptions{ClientOptions: azcore.ClientOptions{Transport: transport}})
	require.NoError(t, err)

	provider := &azureStorage{
		client:        client,
		container:     client.ServiceClient().NewContainerClient("fc-templates"),
		containerName: "fc-templates",
		canDelegate:   true,
	}

	upload, err := provider.UploadSignedURL(t.Context(), "templates/abc/layer.tar", 30*time.Minute)
	require.NoError(t, err)

	assert.Equal(t, 1, transport.calls)
	assert.Equal(t, "userdelegationkey", transport.query.Get("comp"))
	assert.Equal(t, "service", transport.query.Get("restype"))

	assert.Equal(t, map[string]string{"x-ms-blob-type": "BlockBlob"}, upload.Headers)

	signed, err := url.Parse(upload.URL)
	require.NoError(t, err)
	assert.Equal(t, "/fc-templates/templates/abc/layer.tar", signed.Path)

	params := signed.Query()
	assert.Equal(t, "11111111-1111-1111-1111-111111111111", params.Get("skoid"), "a user-delegation SAS is identified by skoid/sktid")
	assert.Equal(t, "22222222-2222-2222-2222-222222222222", params.Get("sktid"))
	assert.Equal(t, "cw", params.Get("sp"))
	assert.Equal(t, "b", params.Get("sr"))
	assert.Equal(t, "https", params.Get("spr"))
	assert.NotEmpty(t, params.Get("sig"))
}

const (
	azureTestBuild = "0b9f1c7e-3d2a-4c55-9a1e-5f6d7c8b9a01"
	// azureTestFile is a complete file of that build as List Blobs shows it.
	azureTestFile = `<Blob><Name>` + azureTestBuild + `/memfile</Name><Properties>` +
		`<Last-Modified>Sun, 20 Dec 2026 10:00:00 GMT</Last-Modified><Etag>0x8DE3F0A1B2C3D4E</Etag></Properties></Blob>`
)

// fakeAzureContainer returns a provider whose container is served by handler.
func fakeAzureContainer(t *testing.T, handler http.HandlerFunc) *azureStorage {
	t.Helper()

	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	client, err := container.NewClientWithNoCredential(server.URL+"/custom-container", nil)
	require.NoError(t, err)

	return &azureStorage{container: client}
}

// azureBlobList is one page of a List Blobs answer that holds the given Blob
// elements. A next marker says that the list goes on in another page.
func azureBlobList(nextMarker string, blobs ...string) string {
	return `<?xml version="1.0" encoding="utf-8"?>` +
		`<EnumerationResults ServiceEndpoint="http://127.0.0.1/" ContainerName="custom-container">` +
		`<Blobs>` + strings.Join(blobs, "") + `</Blobs><NextMarker>` + nextMarker + `</NextMarker></EnumerationResults>`
}

func TestAzureListBuild(t *testing.T) {
	t.Parallel()

	const (
		dir      = azureTestBuild + "/"
		complete = `<Last-Modified>Sun, 20 Dec 2026 10:00:00 GMT</Last-Modified><Etag>0x8DE3F0A1B2C3D4E</Etag>`
	)

	entries := []struct {
		kind string
		blob string
		want BuildObject
	}{
		{
			kind: "a complete file with its labels",
			blob: `<Blob><Name>` + dir + `memfile</Name><Properties>` + complete + `</Properties>` +
				`<Metadata><Team_id>team-a</Team_id><build_origin>pause</build_origin><diff__size>12</diff__size></Metadata></Blob>`,
			want: BuildObject{Name: dir + "memfile", Metadata: ObjectMetadata{
				ObjectMetadataTeamID:      "team-a",
				ObjectMetadataBuildOrigin: string(ObjectOriginPause),
				ObjectMetadataDiffSize:    "12",
			}},
		},
		{
			kind: "a file that is the current version",
			blob: `<Blob><Name>` + dir + `rootfs.ext4</Name><VersionId>2026-12-20T10:00:00.0000000Z</VersionId>` +
				`<IsCurrentVersion>true</IsCurrentVersion><Properties>` + complete + `</Properties></Blob>`,
			want: BuildObject{Name: dir + "rootfs.ext4", Kept: true},
		},
		{
			kind: "an old version",
			blob: `<Blob><Name>` + dir + `rootfs.ext4</Name><VersionId>2026-12-20T09:59:00.0000000Z</VersionId>` +
				`<Properties>` + complete + `</Properties></Blob>`,
			want: BuildObject{Name: dir + "rootfs.ext4", Kept: true},
		},
		{
			kind: "a blob snapshot",
			blob: `<Blob><Name>` + dir + `memfile</Name><Snapshot>2026-12-20T10:00:01.0000000Z</Snapshot>` +
				`<Properties>` + complete + `</Properties></Blob>`,
			want: BuildObject{Name: dir + "memfile"},
		},
		{
			kind: "a deleted file inside a recovery window",
			blob: `<Blob><Name>` + dir + `snapfile</Name><Deleted>true</Deleted><Properties>` + complete +
				`<DeletedTime>Sun, 20 Dec 2026 11:00:00 GMT</DeletedTime><RemainingRetentionDays>6</RemainingRetentionDays></Properties></Blob>`,
			want: BuildObject{Name: dir + "snapfile", Kept: true},
		},
		{
			kind: "an unfinished upload, its ETag and time empty",
			blob: `<Blob><Name>` + dir + `memfile.zstd</Name>` +
				`<Properties><Last-Modified /><Etag /><Content-Length>0</Content-Length></Properties></Blob>`,
			want: BuildObject{Name: dir + "memfile.zstd", Unfinished: true},
		},
		{
			kind: "an unfinished upload, its ETag and time left out",
			blob: `<Blob><Name>` + dir + `rootfs.ext4.zstd</Name>` +
				`<Properties><Content-Length>0</Content-Length></Properties></Blob>`,
			want: BuildObject{Name: dir + "rootfs.ext4.zstd", Unfinished: true},
		},
		{
			kind: "a labelled file without an ETag or a time",
			blob: `<Blob><Name>` + dir + `metadata.json</Name><Properties><Content-Length>0</Content-Length></Properties>` +
				`<Metadata><team_id>team-b</team_id></Metadata></Blob>`,
			want: BuildObject{Name: dir + "metadata.json", Metadata: ObjectMetadata{ObjectMetadataTeamID: "team-b"}},
		},
		{
			kind: "a file with an ETag and no time",
			blob: `<Blob><Name>` + dir + `memfile.header</Name><Properties><Etag>0x8DE3F0A1B2C3D4E</Etag></Properties></Blob>`,
			want: BuildObject{Name: dir + "memfile.header"},
		},
		{
			kind: "a file with a time and no ETag",
			blob: `<Blob><Name>` + dir + `rootfs.ext4.header</Name>` +
				`<Properties><Last-Modified>Sun, 20 Dec 2026 10:00:00 GMT</Last-Modified></Properties></Blob>`,
			want: BuildObject{Name: dir + "rootfs.ext4.header"},
		},
	}

	blobs := make([]string, len(entries))
	for i, entry := range entries {
		blobs[i] = entry.blob
	}

	store := fakeAzureContainer(t, func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		// Without the closing slash the list would reach a folder such as "<build id>-x/".
		assert.Equal(t, dir, query.Get("prefix"))
		assert.ElementsMatch(t,
			[]string{"deleted", "metadata", "snapshots", "uncommittedblobs", "versions"},
			strings.Split(query.Get("include"), ","))

		w.Header().Set("Content-Type", "application/xml")
		// Storage may end a page before the folder ends, also with a page that
		// holds nothing. Entries come before and after it: a list that kept
		// only its last page would pass otherwise.
		switch query.Get("marker") {
		case "":
			_, _ = io.WriteString(w, azureBlobList("page-2", blobs[:1]...))
		case "page-2":
			_, _ = io.WriteString(w, azureBlobList("page-3"))
		default:
			assert.Equal(t, "page-3", query.Get("marker"))
			_, _ = io.WriteString(w, azureBlobList("", blobs[1:]...))
		}
	})

	objects, err := store.ListBuild(t.Context(), uuid.MustParse(azureTestBuild))
	require.NoError(t, err)
	require.Len(t, objects, len(entries))

	for i, entry := range entries {
		assert.Equal(t, entry.want, objects[i], entry.kind)
	}
}

func TestAzureListBuildNeverReadsAnErrorAsEmpty(t *testing.T) {
	t.Parallel()

	answer := func(body string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, body)
		}
	}
	refuse := func(status int, code bloberror.Code) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("X-Ms-Error-Code", string(code))
			w.WriteHeader(status)
		}
	}

	for name, tc := range map[string]struct {
		handler http.HandlerFunc
		wantErr string
	}{
		"an answer without the list element": {
			handler: answer(`<?xml version="1.0" encoding="utf-8"?>` +
				`<EnumerationResults ServiceEndpoint="http://127.0.0.1/" ContainerName="custom-container"></EnumerationResults>`),
			wantErr: "the answer holds no list",
		},
		// Each faulty entry follows a complete one: the list must not return what it read before.
		"an entry without properties": {
			handler: answer(azureBlobList("", azureTestFile, `<Blob><Name>`+azureTestBuild+`/memfile.header</Name></Blob>`)),
			wantErr: "an entry has no properties",
		},
		"an entry without a name": {
			handler: answer(azureBlobList("", azureTestFile, `<Blob><Properties /></Blob>`)),
			wantErr: "an entry's name does not start with it",
		},
		"an entry of a neighbour folder": {
			handler: answer(azureBlobList("", azureTestFile, `<Blob><Name>`+azureTestBuild+`-x/memfile</Name><Properties /></Blob>`)),
			wantErr: "an entry's name does not start with it",
		},
		"a missing container": {
			handler: refuse(http.StatusNotFound, bloberror.ContainerNotFound),
			wantErr: string(bloberror.ContainerNotFound),
		},
		"a refusal": {
			handler: refuse(http.StatusForbidden, bloberror.AuthorizationPermissionMismatch),
			wantErr: string(bloberror.AuthorizationPermissionMismatch),
		},
		"a refusal after a page that held an entry": {
			handler: func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("marker") == "" {
					answer(azureBlobList("page-2", azureTestFile))(w, r)

					return
				}
				refuse(http.StatusForbidden, bloberror.AuthorizationPermissionMismatch)(w, r)
			},
			wantErr: string(bloberror.AuthorizationPermissionMismatch),
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			objects, err := fakeAzureContainer(t, tc.handler).ListBuild(t.Context(), uuid.MustParse(azureTestBuild))
			require.ErrorContains(t, err, tc.wantErr)
			assert.Nil(t, objects)
		})
	}
}

func TestAzureDeleteBuildObject(t *testing.T) {
	t.Parallel()

	const name = azureTestBuild + "/memfile"

	for title, tc := range map[string]struct {
		status   int
		final    string // the header's value; left out when empty
		code     bloberror.Code
		wantKept bool
		wantErr  bool
	}{
		"storage says the delete is final":        {status: http.StatusAccepted, final: "true"},
		"storage says a recovery window keeps it": {status: http.StatusAccepted, final: "false", wantKept: true},
		"storage does not say":                    {status: http.StatusAccepted, wantKept: true},
		"the blob is already gone":                {status: http.StatusNotFound, code: bloberror.BlobNotFound},
		"the container is missing":                {status: http.StatusNotFound, code: bloberror.ContainerNotFound, wantErr: true},
		"the blob is leased":                      {status: http.StatusPreconditionFailed, code: bloberror.LeaseIDMissing, wantErr: true},
		"the delete is refused":                   {status: http.StatusForbidden, code: bloberror.AuthorizationPermissionMismatch, wantErr: true},
	} {
		t.Run(title, func(t *testing.T) {
			t.Parallel()

			var requests atomic.Int32
			store := fakeAzureContainer(t, func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				assert.Equal(t, http.MethodDelete, r.Method)
				assert.Equal(t, "/custom-container/"+name, r.URL.Path)
				assert.Empty(t, r.URL.RawQuery)
				assert.Equal(t, "include", r.Header.Get("X-Ms-Delete-Snapshots"))

				if tc.final != "" {
					w.Header().Set("X-Ms-Delete-Type-Permanent", tc.final)
				}
				if tc.code != "" {
					w.Header().Set("X-Ms-Error-Code", string(tc.code))
				}
				w.WriteHeader(tc.status)
			})

			kept, err := store.DeleteBuildObject(t.Context(), uuid.MustParse(azureTestBuild), name)
			if tc.wantErr {
				require.Truef(t, bloberror.HasCode(err, tc.code), "got %v", err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.wantKept, kept)
			assert.Equal(t, int32(1), requests.Load())
		})
	}
}

func TestAzureDeleteBuildObjectStaysInTheFolder(t *testing.T) {
	t.Parallel()

	var requests atomic.Int32
	store := fakeAzureContainer(t, func(http.ResponseWriter, *http.Request) { requests.Add(1) })

	for _, name := range []string{
		"0b9f1c7e-3d2a-4c55-9a1e-5f6d7c8b9a02/memfile", // another build
		azureTestBuild + "-x/memfile",                  // a neighbour folder
		azureTestBuild,                                 // the folder's own name
		"",
		// Storage may resolve "..": the name would then be another build's file.
		azureTestBuild + "/../0b9f1c7e-3d2a-4c55-9a1e-5f6d7c8b9a02/memfile",
		// A front end that treats "\" as a path separator would resolve "..\" too.
		azureTestBuild + `/..\0b9f1c7e-3d2a-4c55-9a1e-5f6d7c8b9a02/memfile`,
		azureTestBuild + `/..\..\another-container\memfile`,
	} {
		kept, err := store.DeleteBuildObject(t.Context(), uuid.MustParse(azureTestBuild), name)
		require.Error(t, err, "name %q", name)
		assert.False(t, kept)
	}

	assert.Zero(t, requests.Load(), "a refused name must send nothing")
}

// A caller tells a request that got no answer in time from one that storage
// refused by the context error in the chain.
func TestAzureBuildRequestsKeepTheContextError(t *testing.T) {
	t.Parallel()

	store := fakeAzureContainer(t, func(http.ResponseWriter, *http.Request) {})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	objects, err := store.ListBuild(ctx, uuid.MustParse(azureTestBuild))
	require.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, objects)

	kept, err := store.DeleteBuildObject(ctx, uuid.MustParse(azureTestBuild), azureTestBuild+"/memfile")
	require.ErrorIs(t, err, context.Canceled)
	assert.False(t, kept)
}

// limitTransport refuses every request and records how long each was given.
type limitTransport struct{ given []time.Duration }

func (l *limitTransport) Do(req *http.Request) (*http.Response, error) {
	deadline, _ := req.Context().Deadline()
	l.given = append(l.given, time.Until(deadline))

	return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{}, Body: http.NoBody, Request: req}, nil
}

// A request that storage does not answer ends at the provider's own limit,
// whatever time the caller's context has left.
func TestAzureBuildRequestsHaveTheOperationLimit(t *testing.T) {
	t.Parallel()

	transport := &limitTransport{}
	client, err := container.NewClientWithNoCredential("https://myaccount.blob.core.windows.net/fc-templates",
		&container.ClientOptions{ClientOptions: azcore.ClientOptions{Transport: transport}})
	require.NoError(t, err)

	store := &azureStorage{container: client}
	build := uuid.MustParse(azureTestBuild)
	_, err = store.ListBuild(t.Context(), build)
	require.Error(t, err)
	_, err = store.DeleteBuildObject(t.Context(), build, azureTestBuild+"/memfile")
	require.Error(t, err)

	require.Len(t, transport.given, 2)
	for _, given := range transport.given {
		assert.InDelta(t, azureOperationTimeout.Seconds(), given.Seconds(), 1)
	}
}

func TestAzureBucketAddress(t *testing.T) {
	t.Parallel()

	client, err := azblob.NewClientFromConnectionString(
		"BlobEndpoint=https://myaccount.blob.core.windows.net;SharedAccessSignature=sv=2022-11-02&ss=b&sig=fake", nil)
	require.NoError(t, err)

	store := &azureStorage{container: client.ServiceClient().NewContainerClient("fc-templates")}
	require.Contains(t, store.container.URL(), "sig=fake", "the container's URL must hold the token for this test to show anything")

	assert.Equal(t, "https://myaccount.blob.core.windows.net/fc-templates", store.BucketAddress())
}

// The error of a request that was never answered quotes the request's URL,
// and a SAS token is part of that URL.
func TestAzureBuildErrorsHoldNoSASToken(t *testing.T) {
	t.Parallel()

	// The token ends with a newline, as a secret read from a file may: no request's URL parses.
	client, err := azblob.NewClientFromConnectionString(
		"BlobEndpoint=https://myaccount.blob.core.windows.net;SharedAccessSignature=sv=2022-11-02&ss=b&sig=fake\n", nil)
	require.NoError(t, err)

	store := &azureStorage{container: client.ServiceClient().NewContainerClient("fc-templates")}
	build := uuid.MustParse(azureTestBuild)

	_, err = store.ListBuild(t.Context(), build)
	require.ErrorContains(t, err, "https://myaccount.blob.core.windows.net/fc-templates")
	assert.NotContains(t, err.Error(), "sig=fake")

	_, err = store.DeleteBuildObject(t.Context(), build, azureTestBuild+"/memfile")
	require.ErrorContains(t, err, "https://myaccount.blob.core.windows.net/fc-templates")
	assert.NotContains(t, err.Error(), "sig=fake")
}
