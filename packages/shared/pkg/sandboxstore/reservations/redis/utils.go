package redis

import (
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/internal/teamindex"
)

func getStorageIndexKey(teamID string) string {
	return teamindex.LegacyPrefix(teamID).IndexKey()
}

func getKillClaimKey(teamID, sandboxID string) string {
	return teamindex.LegacyPrefix(teamID).KillClaimKey(sandboxID)
}

func getPendingOwnersKey(teamID string) string {
	return teamindex.LegacyPrefix(teamID).PendingOwnersKey()
}

func getResultOwnerKey(teamID, sandboxID string) string {
	return teamindex.LegacyPrefix(teamID).ResultOwnerKey(sandboxID)
}

// getPendingSetKey returns the legacy pending set key for teamID.
func getPendingSetKey(teamID string) string {
	return teamindex.LegacyPrefix(teamID).PendingKey()
}

// getResultKey returns the legacy reservation result key for (teamID, sandboxID).
func getResultKey(teamID, sandboxID string) string {
	return teamindex.LegacyPrefix(teamID).ResultKey(sandboxID)
}

// getReservationRoutingKey returns the PubSub routing key for reservation completion notifications.
func getReservationRoutingKey(teamID, sandboxID string) string {
	return teamindex.ReservationRoutingKey(teamID, sandboxID)
}

func getWaiterKey(teamID, sandboxID string) string {
	return teamindex.LegacyPrefix(teamID).WaitersKey(sandboxID)
}
