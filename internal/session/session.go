package session

import "context"

// Manager maintains connection ownership for online user routes.
type Manager interface {
	// Bind claims the route and returns the previous gateway node, if any.
	Bind(ctx context.Context, userID, nodeID, connID string) (prevNodeID string, err error)

	// Unbind removes a route only when both nodeID and connID match.
	Unbind(ctx context.Context, userID, nodeID, connID string) error

	// Refresh extends the route TTL only when both nodeID and connID match.
	Refresh(ctx context.Context, userID, nodeID, connID string) error

	// GetUserGateway returns the gateway node hosting userID, or "" if offline.
	GetUserGateway(ctx context.Context, userID string) (string, error)
}
