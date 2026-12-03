package message

import (
	"context"
	"errors"
	"fmt"

	mysqlDriver "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

// MySQLStore implements Store backed by MySQL via GORM.
type MySQLStore struct {
	db *gorm.DB
}

func NewMySQLStore(db *gorm.DB) *MySQLStore {
	return &MySQLStore{db: db}
}

const identifierCollation = "utf8mb4_0900_bin"

// ErrMessageIDConflict indicates that a message ID belongs to a different submission.
var ErrMessageIDConflict = errors.New("message ID conflict")

// AutoMigrate creates missing tables and upgrades identifier columns in existing databases.
func (s *MySQLStore) AutoMigrate(ctx context.Context) error {
	db := s.db.WithContext(ctx)
	if err := db.Set("gorm:table_options", "ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE="+identifierCollation).
		AutoMigrate(&Message{}, &GroupMember{}); err != nil {
		return err
	}
	// GORM's type comparison does not detect collation changes on existing columns.
	for _, table := range []struct {
		name    string
		columns []string
		ddl     string
	}{
		{
			name: "messages", columns: []string{"msg_id", "from_user_id", "to_user_id", "group_id"},
			ddl: "ALTER TABLE messages DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin, " +
				"MODIFY msg_id VARCHAR(64) COLLATE utf8mb4_0900_bin NOT NULL, " +
				"MODIFY from_user_id VARCHAR(64) COLLATE utf8mb4_0900_bin NOT NULL, " +
				"MODIFY to_user_id VARCHAR(64) COLLATE utf8mb4_0900_bin NOT NULL, " +
				"MODIFY group_id VARCHAR(64) COLLATE utf8mb4_0900_bin NOT NULL DEFAULT ''",
		},
		{
			name: "group_members", columns: []string{"group_id", "user_id"},
			ddl: "ALTER TABLE group_members DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin, " +
				"MODIFY group_id VARCHAR(64) COLLATE utf8mb4_0900_bin NOT NULL, " +
				"MODIFY user_id VARCHAR(64) COLLATE utf8mb4_0900_bin NOT NULL",
		},
	} {
		var matching int
		if err := db.Raw(`SELECT COUNT(*) FROM information_schema.COLUMNS
			WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME IN (?) AND COLLATION_NAME = ?`,
			table.name, table.columns, identifierCollation).Scan(&matching).Error; err != nil {
			return err
		}
		if matching != len(table.columns) {
			if err := db.Exec(table.ddl).Error; err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *MySQLStore) SaveIdempotent(ctx context.Context, msg *Message) (bool, error) {
	db := s.db.WithContext(ctx)
	err := db.Create(msg).Error
	if err == nil {
		return true, nil
	}
	var duplicate *mysqlDriver.MySQLError
	if !errors.As(err, &duplicate) || duplicate.Number != 1062 {
		return false, fmt.Errorf("save message: %w", err)
	}

	var existing Message
	if err := db.Where("msg_id = ?", msg.MsgID).First(&existing).Error; err != nil {
		return false, fmt.Errorf("lookup duplicate message: %w", err)
	}
	if existing.FromUserID != msg.FromUserID || existing.ChatType != msg.ChatType ||
		existing.ToUserID != msg.ToUserID || existing.GroupID != msg.GroupID || existing.Content != msg.Content {
		return false, ErrMessageIDConflict
	}
	*msg = existing
	return false, nil
}

func (s *MySQLStore) ListOfflineMessages(ctx context.Context, userID string, afterSeq uint64, limit int) ([]Message, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	var msgs []Message
	err := s.db.WithContext(ctx).
		Where("id > ? AND (to_user_id = ? OR (chat_type = ? AND from_user_id <> ? AND group_id IN (SELECT group_id FROM group_members WHERE user_id = ?)))",
			afterSeq, userID, ChatTypeGroup, userID, userID).
		Order("id ASC").
		Limit(limit).
		Find(&msgs).Error
	if err != nil {
		return nil, fmt.Errorf("list offline messages: %w", err)
	}
	return msgs, nil
}

func (s *MySQLStore) ListGroupMembers(ctx context.Context, groupID string) ([]string, error) {
	var members []string
	err := s.db.WithContext(ctx).Model(&GroupMember{}).Where("group_id = ?", groupID).Pluck("user_id", &members).Error
	return members, err
}
