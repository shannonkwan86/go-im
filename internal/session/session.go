package session

import "context"

// Manager maintains the mapping between online userIDs and their hosting gateway nodeID.
type Manager interface {
	// Bind associates userID with nodeID and returns the previous nodeID (if any)
	// so callers can detect cross-node duplicate logins.
	Bind(ctx context.Context, userID, nodeID string) (prevNodeID string, err error)

	// Unbind removes userID's mapping ONLY if it still points to nodeID
	// (compare-and-delete to avoid racing with a newer reconnection).
	Unbind(ctx context.Context, userID, nodeID string) error

	// Refresh extends the TTL of an active session mapping.
	Refresh(ctx context.Context, userID, nodeID string) error

	// GetUserGateway returns the gateway nodeID hosting userID, or "" if offline.
	GetUserGateway(ctx context.Context, userID string) (string, error)
}
