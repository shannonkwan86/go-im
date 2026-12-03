package message

import "time"

const (
	ChatTypeSingle = "single"
	ChatTypeGroup  = "group"
)

// Message represents a persisted IM message in MySQL.
// MsgID has a UNIQUE constraint to guarantee idempotent persistence on retries.
type Message struct {
	ID         uint64    `gorm:"primaryKey;autoIncrement"`
	MsgID      string    `gorm:"type:varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;uniqueIndex:uk_msg_id;not null"`
	ChatType   string    `gorm:"type:varchar(16);not null;default:'single'"`
	FromUserID string    `gorm:"type:varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;not null;index:idx_from_user"`
	ToUserID   string    `gorm:"type:varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;not null;index:idx_to_user_id,priority:1"`
	GroupID    string    `gorm:"type:varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;not null;default:'';index:idx_group_id"`
	Content    string    `gorm:"type:text;not null"`
	CreatedAt  time.Time `gorm:"type:datetime(3);not null;default:CURRENT_TIMESTAMP(3);autoCreateTime"`
}

func (Message) TableName() string {
	return "messages"
}

// GroupMember associates a user with a group.
type GroupMember struct {
	ID        uint64    `gorm:"primaryKey;autoIncrement"`
	GroupID   string    `gorm:"type:varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;not null;uniqueIndex:uk_group_user"`
	UserID    string    `gorm:"type:varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;not null;uniqueIndex:uk_group_user"`
	CreatedAt time.Time `gorm:"type:datetime(3);not null;default:CURRENT_TIMESTAMP(3);autoCreateTime"`
}
