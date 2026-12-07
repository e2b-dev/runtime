package handlers

import (
	"context"
	"errors"
	"maps"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/middleware/idempotency"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	sharedgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc"
	managementv1 "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/secretsstore/management"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	"github.com/e2b-dev/infra/packages/shared/pkg/secretsstore"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	sharedUtils "github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// The messages a secrets handler answers with. A caller learns the class of
// the failure and nothing else.
const (
	secretsInvalidRequestMessage        = "Invalid secrets request"
	secretsUnauthorizedMessage          = "You are not authenticated"
	secretsUnavailableMessage           = "Secrets are not available for this team"
	secretsNotFoundMessage              = "Secret not found"
	secretsConflictMessage              = "Secret cannot be modified in its current state"
	secretsBackendMessage               = "Secrets backend error"
	secretsBackendTimeoutMessage        = "Secrets backend timed out"
	secretsRandomizedUnsupportedMessage = "Secrets backend does not support randomized placeholders"
)

const (
	// secretsBackendTimeout bounds one management call. A caller deadline that
	// is already shorter wins, since context.WithTimeout keeps the earlier one.
	secretsBackendTimeout  = 25 * time.Second
	secretLimitReachedCode = "secret_limit_reached"

	// secretsReadinessService is the health service a backend reports SERVING
	// only while it can take management calls.
	secretsReadinessService = "readiness"
)

// Client-facing messages. They are fixed and carry no request material: no
// selector, value, metadata, pagination token, or backend text ever reaches a
// client, a log, or a span through them.

// Internal errors recorded alongside those messages. They are constants for the
// same reason: whatever the backend said stays on the private hop.
var (
	errSecretsRequestInvalid  = errors.New("secrets request rejected before the backend call")
	errSecretsBackendCall     = errors.New("secrets backend call failed")
	errSecretsBackendResponse = errors.New("secrets backend returned an unusable response")
)

// newSecretsManagementClient dials the secrets store management backend; see
// sharedgrpc.NewReadinessBalancedClient.
func newSecretsManagementClient(address string, creds credentials.TransportCredentials) (*grpc.ClientConn, error) {
	return sharedgrpc.NewReadinessBalancedClient(address, creds, secretsReadinessService, "secrets store management")
}

// PostSecrets creates a secret with its first version.
func (a *APIStore) PostSecrets(c *gin.Context, _ api.PostSecretsParams) {
	c.Header("Cache-Control", "no-store")

	client, projectID, team, ok := a.secretsBackend(c)
	if !ok {
		return
	}

	// The same body fails the same way on every retry, so the client is told not to retry.
	invalidRequest := &apierrors.APIError{Code: http.StatusBadRequest, ClientMsg: secretsInvalidRequestMessage, Retryable: apierrors.NoRetry}

	var body api.PostSecretsJSONRequestBody
	if err := c.ShouldBindJSON(&body); err != nil {
		apierrors.SendAPIError(c, invalidRequest)
		telemetry.ReportError(c.Request.Context(), "secrets request body is not valid", errSecretsRequestInvalid)

		return
	}

	name, err := secretsstore.NormalizeName(body.Name)
	if err != nil {
		apierrors.SendAPIError(c, invalidRequest)
		telemetry.ReportError(c.Request.Context(), "secrets request carries an invalid name", errSecretsRequestInvalid)

		return
	}

	randomized := sharedUtils.DerefOrDefault(body.RandomizedPlaceholder, false)
	request := &managementv1.CreateSecretRequest{
		ProjectId:           projectID,
		Name:                name,
		Value:               []byte(body.Value),
		Metadata:            secretMetadataValues(body.Metadata),
		ProjectSecretsLimit: projectSecretsLimit(team),
	}

	// The value stays out of the idempotency fingerprint so Redis holds nothing
	// derived from it; a key reused with a different value replays the first result.
	// An omitted or false option leaves the fingerprint of an older request unchanged.
	fingerprint := struct {
		Name                  string              `json:"name"`
		Metadata              *api.SecretMetadata `json:"metadata,omitempty"`
		RandomizedPlaceholder bool                `json:"randomizedPlaceholder,omitempty"`
	}{body.Name, body.Metadata, randomized}

	idempotency.Execute(c, fingerprint, func() *apierrors.APIError {
		ctx, cancel := context.WithTimeout(c.Request.Context(), secretsBackendTimeout)
		defer cancel()

		backendSecret, err := createSecret(ctx, client, request, randomized)
		if err != nil {
			publicError := reportSecretsBackendError(c.Request.Context(), err)
			if randomized && status.Code(err) == codes.Unimplemented {
				publicError.ClientMsg = secretsRandomizedUnsupportedMessage
				publicError.Retryable = apierrors.NoRetry
			}

			return publicError
		}

		secret, ok := secretFromBackend(backendSecret)
		placeholder := backendSecret.GetPlaceholder()
		if !randomized && placeholder == "" {
			// An older backend can complete a plain create without the field.
			placeholder = secretsstore.LegacyPlaceholder(name)
		}
		mode := secretPlaceholderMode(name, placeholder)
		if !ok || secret.Name != name || mode == nil || *mode != randomized {
			telemetry.ReportCriticalError(c.Request.Context(), "secrets backend response was unusable", errSecretsBackendResponse)

			return &apierrors.APIError{Code: http.StatusBadGateway, ClientMsg: secretsBackendMessage, Retryable: apierrors.UndefinedRetry}
		}

		// The idempotency record keeps this response, placeholder included, so
		// a replay returns it without another backend call.
		secret.RandomizedPlaceholder = mode
		secret.Placeholder = &placeholder
		c.JSON(http.StatusCreated, secret)

		return nil
	})
}

func createSecret(ctx context.Context, client managementv1.SecretManagementServiceClient, request *managementv1.CreateSecretRequest, randomized bool) (*managementv1.Secret, error) {
	if randomized {
		// An older backend rejects the method before it can write a name-based secret.
		response, err := client.CreateSecretWithRandomizedPlaceholder(ctx, &managementv1.CreateSecretWithRandomizedPlaceholderRequest{
			ProjectId:           request.GetProjectId(),
			Name:                request.GetName(),
			Value:               request.GetValue(),
			Metadata:            request.GetMetadata(),
			ProjectSecretsLimit: request.GetProjectSecretsLimit(),
		})

		return response.GetSecret(), err
	}

	response, err := client.CreateSecret(ctx, request)

	return response.GetSecret(), err
}

// GetSecrets lists the project's secrets.
func (a *APIStore) GetSecrets(c *gin.Context, params api.GetSecretsParams) {
	c.Header("Cache-Control", "no-store")

	client, projectID, team, ok := a.secretsBackend(c)
	if !ok {
		return
	}

	// The backend owns the paging limits: it substitutes its default page
	// size for an absent limit and refuses an excessive one. The spec's
	// minimum keeps zero and negatives from ever reaching this handler.
	request := &managementv1.ListSecretsRequest{
		ProjectId:           projectID,
		IncludePlaceholders: !team.ReadOnly(),
	}

	if params.Limit != nil {
		request.Limit = *params.Limit
	}

	if params.NextToken != nil {
		request.NextToken = *params.NextToken
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), secretsBackendTimeout)
	defer cancel()

	response, err := client.ListSecrets(ctx, request)
	if err != nil {
		a.sendSecretsBackendError(c, err)

		return
	}

	secrets := make([]api.Secret, 0, len(response.GetSecrets()))
	for _, backendSecret := range response.GetSecrets() {
		secret, secretOK := secretFromBackend(backendSecret)
		if !secretOK {
			a.sendSecretsBackendResponseError(c)

			return
		}

		if request.GetIncludePlaceholders() {
			placeholder := backendSecret.GetPlaceholder()
			secret.RandomizedPlaceholder = secretPlaceholderMode(secret.Name, placeholder)
			if secret.RandomizedPlaceholder != nil {
				secret.Placeholder = &placeholder
			}
		}
		secrets = append(secrets, secret)
	}

	if nextToken := response.GetNextToken(); nextToken != "" {
		c.Header("X-Next-Token", nextToken)
	}

	c.JSON(http.StatusOK, secrets)
}

// GetSecretsSecretID returns one secret's metadata and, for a caller with write
// access, its placeholder.
func (a *APIStore) GetSecretsSecretID(c *gin.Context, secretID api.SecretID, params api.GetSecretsSecretIDParams) {
	c.Header("Cache-Control", "no-store")

	client, projectID, team, ok := a.secretsBackend(c)
	if !ok {
		return
	}

	ref, ok := secretRef(secretID)
	if !ok {
		a.rejectSecretsRequest(c, "secrets request carries an invalid selector")

		return
	}

	required := sharedUtils.DerefOrDefault(params.IncludePlaceholder, false)
	if required && team.ReadOnly() {
		a.sendAPIStoreError(c, http.StatusForbidden, "Your role on this team is read-only")

		return
	}
	includePlaceholder := required || (params.IncludePlaceholder == nil && !team.ReadOnly())

	ctx, cancel := context.WithTimeout(c.Request.Context(), secretsBackendTimeout)
	defer cancel()

	response, err := client.GetSecret(ctx, &managementv1.GetSecretRequest{
		ProjectId: projectID,
		Secret:    ref,
	})
	if err != nil {
		a.sendSecretsBackendError(c, err)

		return
	}

	backendSecret := response.GetSecret()
	secret, ok := secretFromBackend(backendSecret)
	if !ok {
		a.sendSecretsBackendResponseError(c)

		return
	}

	placeholder := backendSecret.GetPlaceholder()
	secret.RandomizedPlaceholder = secretPlaceholderMode(secret.Name, placeholder)
	if includePlaceholder {
		if !secretMatchesRef(secret, ref) || (required && secret.RandomizedPlaceholder == nil) {
			a.sendSecretsBackendResponseError(c)

			return
		}
		if secret.RandomizedPlaceholder != nil {
			secret.Placeholder = &placeholder
		}
	}

	c.JSON(http.StatusOK, secret)
}

// PostSecretsSecretID replaces a secret's value by appending a version.
func (a *APIStore) PostSecretsSecretID(c *gin.Context, secretID api.SecretID) {
	c.Header("Cache-Control", "no-store")

	client, projectID, _, ok := a.secretsBackend(c)
	if !ok {
		return
	}

	ref, ok := secretRef(secretID)
	if !ok {
		a.rejectSecretsRequest(c, "secrets request carries an invalid selector")

		return
	}

	var body api.PostSecretsSecretIDJSONRequestBody
	if err := c.ShouldBindJSON(&body); err != nil {
		a.rejectSecretsRequest(c, "secrets request body is not valid")

		return
	}

	value := []byte(body.Value)

	request := &managementv1.UpdateSecretRequest{
		ProjectId: projectID,
		Secret:    ref,
		Value:     value,
	}

	// An omitted metadata object preserves what the secret already carries; a
	// present one - including an empty object - replaces it.
	if body.Metadata != nil {
		request.Metadata = &managementv1.SecretMetadata{Values: secretMetadataValues(body.Metadata)}
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), secretsBackendTimeout)
	defer cancel()

	response, err := client.UpdateSecret(ctx, request)
	if err != nil {
		a.sendSecretsBackendError(c, err)

		return
	}

	backendSecret := response.GetSecret()
	secret, ok := secretFromBackend(backendSecret)
	if !ok {
		a.sendSecretsBackendResponseError(c)

		return
	}

	secret.RandomizedPlaceholder = secretPlaceholderMode(secret.Name, backendSecret.GetPlaceholder())
	c.JSON(http.StatusOK, secret)
}

// DeleteSecretsSecretID revokes a secret.
func (a *APIStore) DeleteSecretsSecretID(c *gin.Context, secretID api.SecretID) {
	c.Header("Cache-Control", "no-store")

	client, projectID, _, ok := a.secretsBackend(c)
	if !ok {
		return
	}

	ref, ok := secretRef(secretID)
	if !ok {
		a.rejectSecretsRequest(c, "secrets request carries an invalid selector")

		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), secretsBackendTimeout)
	defer cancel()

	if _, err := client.DeleteSecret(ctx, &managementv1.DeleteSecretRequest{
		ProjectId: projectID,
		Secret:    ref,
	}); err != nil {
		a.sendSecretsBackendError(c, err)

		return
	}

	c.Status(http.StatusNoContent)
}

// secretsBackend resolves the authenticated team into the trusted project the
// backend is asked about, and reports whether the routes are available at all.
// The gate is evaluated after authentication, and a missing backend address is
// indistinguishable from a closed gate, so an unauthenticated or ungated caller
// learns nothing about the rollout.
func (a *APIStore) secretsBackend(c *gin.Context) (managementv1.SecretManagementServiceClient, string, *types.Team, bool) {
	ctx := c.Request.Context()

	team, ok := auth.GetTeamInfo(c)
	if !ok || team == nil {
		a.sendAPIStoreError(c, http.StatusUnauthorized, secretsUnauthorizedMessage)

		return nil, "", nil, false
	}

	telemetry.SetAttributes(ctx, telemetry.WithTeamID(team.ID.String()))

	if !a.featureFlags.BoolFlag(ctx, featureflags.CustomerSecretsFlag) {
		a.sendAPIStoreError(c, http.StatusForbidden, secretsUnavailableMessage)

		return nil, "", nil, false
	}
	client := a.secretsManagement
	if team.ClusterID != nil && *team.ClusterID != consts.LocalClusterID {
		// Read the registered placement before sending any secret material.
		// The discovery pool may still contain the pre-activation cluster.
		lookupCtx, cancel := context.WithTimeout(ctx, secretsBackendTimeout)
		defer cancel()
		record, err := a.lookUpCluster(lookupCtx, team.ClusterID)
		if err != nil || record == nil {
			a.sendAPIStoreError(c, http.StatusServiceUnavailable, secretsBackendMessage)

			return nil, "", nil, false
		}
		if !record.GetSecretStoreEnabled() {
			a.sendAPIStoreError(c, http.StatusForbidden, "Enable Secret Store in cluster Settings to manage secrets for this project")

			return nil, "", nil, false
		}
		if !record.GetEndpointTls() {
			a.sendAPIStoreError(c, http.StatusForbidden, secretsUnavailableMessage)

			return nil, "", nil, false
		}
		cluster, _ := a.clusters.GetClusterById(*team.ClusterID)
		client = cluster.SecretsManagementFor(record.GetEndpoint(), record.GetEndpointTls(), record.GetSecretStoreToken())
		if client == nil {
			a.sendAPIStoreError(c, http.StatusServiceUnavailable, secretsBackendMessage)

			return nil, "", nil, false
		}
	}
	if client == nil {
		a.sendAPIStoreError(c, http.StatusForbidden, secretsUnavailableMessage)

		return nil, "", nil, false
	}

	// The project is the team under the name the backend uses. The UUID is
	// carried across unchanged; the public "prj_" spelling never goes on the
	// wire, and no tenant field a client sent is consulted.
	projectID := uuid.UUID(id.ConvertTeamIDToProjectID(team.ID)).String()

	return client, projectID, team, true
}

// projectSecretsLimit is the cap the backend enforces on a create: the team's
// resolved limit, clamped to what the wire carries.
func projectSecretsLimit(team *types.Team) int32 {
	return int32(min(team.Limits.MaxSecrets, math.MaxInt32))
}

// rejectSecretsRequest answers a request the API itself refused. reason is a
// fixed string chosen by the caller, never derived from the request.
func (a *APIStore) rejectSecretsRequest(c *gin.Context, reason string) {
	a.sendAPIStoreError(c, http.StatusBadRequest, secretsInvalidRequestMessage)
	telemetry.ReportError(c.Request.Context(), reason, errSecretsRequestInvalid)
}

// sendSecretsBackendError maps a management failure onto the public status. The
// gRPC status description is never parsed, logged, or returned. Only its code
// and the typed quota detail determine the public response.
func (a *APIStore) sendSecretsBackendError(c *gin.Context, err error) {
	publicError := reportSecretsBackendError(c.Request.Context(), err)
	// Only secret creation declares Should-Retry in the spec.
	publicError.Retryable = apierrors.UndefinedRetry
	apierrors.SendAPIError(c, publicError)
}

func reportSecretsBackendError(ctx context.Context, err error) *apierrors.APIError {
	publicError := secretsBackendStatus(err)
	telemetry.ReportErrorByCode(ctx, publicError.Code, "secrets backend call failed", errSecretsBackendCall,
		attribute.String("rpc.grpc.status_code", status.Code(err).String()),
	)

	return publicError
}

// sendSecretsBackendResponseError answers a response the API cannot trust. A
// partially converted secret is never returned.
func (a *APIStore) sendSecretsBackendResponseError(c *gin.Context) {
	a.sendAPIStoreError(c, http.StatusBadGateway, secretsBackendMessage)
	telemetry.ReportCriticalError(c.Request.Context(), "secrets backend response was unusable", errSecretsBackendResponse)
}

// secretsBackendStatus is the whole public error contract of the private hop.
// NoRetry marks the refusals the backend makes before anything is published,
// so the same request fails the same way; every other outcome leaves retry
// undefined.
func secretsBackendStatus(err error) *apierrors.APIError {
	st, ok := status.FromError(err)
	if !ok {
		return &apierrors.APIError{Code: http.StatusBadGateway, ClientMsg: secretsBackendMessage}
	}

	switch st.Code() {
	case codes.InvalidArgument:
		return &apierrors.APIError{Code: http.StatusBadRequest, ClientMsg: secretsInvalidRequestMessage, Retryable: apierrors.NoRetry}
	case codes.NotFound:
		return &apierrors.APIError{Code: http.StatusNotFound, ClientMsg: secretsNotFoundMessage}
	case codes.AlreadyExists:
		return &apierrors.APIError{Code: http.StatusConflict, ClientMsg: secretsConflictMessage, Retryable: apierrors.NoRetry}
	case codes.Aborted, codes.FailedPrecondition:
		return &apierrors.APIError{Code: http.StatusConflict, ClientMsg: secretsConflictMessage}
	case codes.ResourceExhausted:
		return secretsExhaustedStatus(st)
	case codes.DeadlineExceeded:
		return &apierrors.APIError{Code: http.StatusGatewayTimeout, ClientMsg: secretsBackendTimeoutMessage}
	case codes.Unauthenticated, codes.PermissionDenied:
		// The API's own credentials were refused: a client cannot fix it by retrying.
		return &apierrors.APIError{Code: http.StatusBadGateway, ClientMsg: secretsBackendMessage, Retryable: apierrors.NoRetry}
	default:
		// Unavailable, Unimplemented, Internal, Unknown and everything else
		// the backend may grow are one outcome to a client: the backend did
		// not answer usefully.
		return &apierrors.APIError{Code: http.StatusBadGateway, ClientMsg: secretsBackendMessage}
	}
}

// secretsExhaustedStatus splits RESOURCE_EXHAUSTED by its typed detail. The
// contract carries exactly one ManagementErrorDetail and nothing else, so a
// missing, repeated, foreign, unspecified or unrecognized detail is a response
// the API cannot act on: it is a malformed answer, not a lenient one. The
// status description stays private; only the typed, client-visible reason
// details for a secret limit error are returned.
func secretsExhaustedStatus(st *status.Status) *apierrors.APIError {
	details := st.Details()
	if len(details) != 1 {
		return &apierrors.APIError{Code: http.StatusBadGateway, ClientMsg: secretsBackendMessage}
	}

	detail, ok := details[0].(*managementv1.ManagementErrorDetail)
	if !ok {
		return &apierrors.APIError{Code: http.StatusBadGateway, ClientMsg: secretsBackendMessage}
	}

	switch detail.GetReason() {
	case managementv1.ManagementErrorReason_MANAGEMENT_ERROR_REASON_SECRET_LIMIT_REACHED:
		publicError := &apierrors.APIError{
			Code:      http.StatusConflict,
			ClientMsg: "Project secret limit reached",
			ErrorCode: secretLimitReachedCode,
			Retryable: apierrors.NoRetry,
		}
		if reasonDetails := detail.GetReasonDetails(); reasonDetails != "" {
			publicError.ClientMsg = reasonDetails
		}

		return publicError
	case managementv1.ManagementErrorReason_MANAGEMENT_ERROR_REASON_VALUE_TOO_LARGE:
		return &apierrors.APIError{Code: http.StatusBadRequest, ClientMsg: secretsInvalidRequestMessage, Retryable: apierrors.NoRetry}
	default:
		// Unspecified today, and whatever the contract grows tomorrow.
		return &apierrors.APIError{Code: http.StatusBadGateway, ClientMsg: secretsBackendMessage}
	}
}

// secretRef builds the backend selector from one path segment. A selector that
// looks like an identifier is parsed as one and never falls back to a name, so
// "sec_" is reserved however it was written.
func secretRef(selector string) (*managementv1.SecretRef, bool) {
	// Classification is done on the trimmed, lowercased form, so " SEC_FOO "
	// is an identifier - an invalid one - rather than a name.
	classified := strings.ToLower(strings.TrimSpace(selector))

	// A canonical secret identifier starts with the secret kind's prefix and
	// its separator. The separator stays in the check: only "sec_" is
	// reserved, while plain names such as "secret-key" remain valid.
	if strings.HasPrefix(classified, id.SecretIDPrefix) {
		secretID, err := id.ParseSecretID(classified)
		if err != nil {
			return nil, false
		}

		return &managementv1.SecretRef{
			Ref: &managementv1.SecretRef_SecretId{SecretId: secretID.String()},
		}, true
	}

	name, err := secretsstore.NormalizeName(selector)
	if err != nil {
		return nil, false
	}

	return &managementv1.SecretRef{Ref: &managementv1.SecretRef_Name{Name: name}}, true
}

// secretMatchesRef reports whether the backend answered for the secret the
// selector named. A name selector is already canonical.
func secretMatchesRef(secret api.Secret, ref *managementv1.SecretRef) bool {
	if secretID := ref.GetSecretId(); secretID != "" {
		return secret.SecretID == secretID
	}

	return secret.Name == ref.GetName()
}

// secretMetadataValues copies an optional request metadata object into the map
// the backend expects. An omitted object is an empty map, which is what an
// omitted metadata means on create and what an explicit "{}" means on update.
func secretMetadataValues(metadata *api.SecretMetadata) map[string]string {
	values := make(map[string]string)
	if metadata == nil {
		return values
	}

	maps.Copy(values, *metadata)

	return values
}

// secretFromBackend converts a backend secret into the public metadata,
// defensively: anything missing, non-canonical or out of range makes the whole
// response unusable rather than a partially trusted answer. It never copies a
// placeholder.
func secretFromBackend(secret *managementv1.Secret) (api.Secret, bool) {
	if secret == nil {
		return api.Secret{}, false
	}

	secretID, err := id.ParseSecretID(secret.GetSecretId())
	if err != nil || secretID.String() != secret.GetSecretId() {
		return api.Secret{}, false
	}

	name, err := secretsstore.NormalizeName(secret.GetName())
	if err != nil || name != secret.GetName() {
		return api.Secret{}, false
	}

	if secret.GetCurrentVersion() <= 0 {
		return api.Secret{}, false
	}

	createdAt, ok := secretTimestamp(secret.GetCreatedAt())
	if !ok {
		return api.Secret{}, false
	}

	updatedAt, ok := secretTimestamp(secret.GetUpdatedAt())
	if !ok {
		return api.Secret{}, false
	}

	// Metadata is always present in a response, empty as "{}".
	metadata := make(api.SecretMetadata, len(secret.GetMetadata()))
	maps.Copy(metadata, secret.GetMetadata())

	return api.Secret{
		SecretID:       secret.GetSecretId(),
		Name:           name,
		CurrentVersion: secret.GetCurrentVersion(),
		Metadata:       metadata,
		CreatedAt:      createdAt,
		UpdatedAt:      updatedAt,
	}, true
}

// An older replica may omit the placeholder even for a protected secret.
func secretPlaceholderMode(name, placeholder string) *bool {
	switch {
	case placeholder == secretsstore.LegacyPlaceholder(name):
		return new(false)
	case secretsstore.IsProtectedPlaceholder(placeholder):
		return new(true)
	default:
		return nil
	}
}

func secretTimestamp(timestamp *timestamppb.Timestamp) (time.Time, bool) {
	if !timestamp.IsValid() || timestamp.GetSeconds() <= 0 {
		return time.Time{}, false
	}

	return timestamp.AsTime().UTC(), true
}
