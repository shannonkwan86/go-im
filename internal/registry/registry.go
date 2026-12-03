package registry

import "context"

// Registry manages gateway node registration, liveness heartbeats, and discovery.
type Registry interface {
	// Register registers this gateway node with a TTL lease.
	Register(ctx context.Context, nodeID, addr string) error

	// StartHeartbeat periodically renews the node lease until ctx is cancelled and returns a completion channel.
	StartHeartbeat(ctx context.Context, nodeID, addr string) <-chan struct{}

	// Unregister explicitly removes the node on graceful shutdown.
	Unregister(ctx context.Context, nodeID string) error

	// IsNodeAlive checks whether a target gateway node still has an active lease.
	IsNodeAlive(ctx context.Context, nodeID string) (bool, error)

	// ListNodes returns all currently alive gateway node IDs.
	ListNodes(ctx context.Context) ([]string, error)
}
