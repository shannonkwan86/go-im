package message

import "context"

// Store abstracts message persistence and offline/group queries.
type Store interface {
	// SaveIdempotent inserts a message if MsgID does not exist yet.
	// Returns (inserted=true) for a new message, or (inserted=false) if duplicate.
	SaveIdempotent(ctx context.Context, msg *Message) (inserted bool, err error)

	// ListOfflineMessages returns messages sent to userID with ID > afterSeq, ordered by ID ASC.
	ListOfflineMessages(ctx context.Context, userID string, afterSeq uint64, limit int) ([]Message, error)

	// ListGroupMembers returns all userIDs belonging to groupID.
	// TODO(group-chat): implement group_members table and query.
	ListGroupMembers(ctx context.Context, groupID string) ([]string, error)
}
