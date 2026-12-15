package redis

import (
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	storage_redis "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/storage/redis"
)

const (
	reservationsKey  = "reservations"
	pendingKey       = "pending"
	pendingOwnersKey = "pending-owners"
	resultOwnerKey   = "result-owner"
	resultKey        = "result"
	killedKey        = "killed"
	waitersKey       = "waiters"
	notifySuffix     = "notify"
)

// getStorageIndexKey returns the existing storage team index key (read-only).
func getStorageIndexKey(teamID string) string {
	return storage_redis.GetSandboxStorageTeamIndexKey(teamID)
}

// getReservationPrefix returns the reservation prefix under the storage team key.
// e.g. sandbox:storage:{teamID}:reservations
func getReservationPrefix(teamID string) string {
	return redis_utils.CreateKey(storage_redis.GetTeamPrefix(teamID), reservationsKey)
}

// getPendingSetKey returns the key for the pending set of sandbox IDs being created.
// e.g. sandbox:storage:{teamID}:reservations:pending
func getPendingSetKey(teamID string) string {
	return redis_utils.CreateKey(getReservationPrefix(teamID), pendingKey)
}

func getPendingOwnersKey(teamID string) string {
	return redis_utils.CreateKey(getReservationPrefix(teamID), pendingOwnersKey)
}

func getResultOwnerKey(teamID, sandboxID string) string {
	return redis_utils.CreateKey(getReservationPrefix(teamID), sandboxID, resultOwnerKey)
}

// getResultKey returns the key for a sandbox creation result.
// e.g. sandbox:storage:{teamID}:reservations:sandboxID:result
func getResultKey(teamID, sandboxID string) string {
	return redis_utils.CreateKey(getReservationPrefix(teamID), sandboxID, resultKey)
}

// getReservationRoutingKey is PubSub routing key for reservation completion notifications.
// e.g. sandbox:storage:{teamID}:reservations:sandboxID:notify
func getReservationRoutingKey(teamID, sandboxID string) string {
	return redis_utils.CreateKey(getReservationPrefix(teamID), sandboxID, notifySuffix)
}

// getKillClaimKey returns the key for a delete's claim on a sandbox ID.
// e.g. sandbox:storage:{teamID}:reservations:sandboxID:killed
func getKillClaimKey(teamID, sandboxID string) string {
	return redis_utils.CreateKey(getReservationPrefix(teamID), sandboxID, killedKey)
}

// getWaiterKey returns the same-slot waiter marker key for WaitForStart.
// e.g. sandbox:storage:{teamID}:reservations:sandboxID:waiters
func getWaiterKey(teamID, sandboxID string) string {
	return redis_utils.CreateKey(getReservationPrefix(teamID), sandboxID, waitersKey)
}
