package message

import (
	"context"
	"fmt"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// MySQLStore implements Store backed by MySQL via GORM.
type MySQLStore struct {
	db *gorm.DB
}

func NewMySQLStore(db *gorm.DB) *MySQLStore {
	return &MySQLStore{db: db}
}

// AutoMigrate ensures the message and group membership tables exist during local development.
func (s *MySQLStore) AutoMigrate() error {
	return s.db.Set("gorm:table_options", "ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci").
		AutoMigrate(&Message{}, &GroupMember{})
}

func (s *MySQLStore) SaveIdempotent(ctx context.Context, msg *Message) (bool, error) {
	tx := s.db.WithContext(ctx).
		Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "msg_id"}},
			DoNothing: true,
		}).
		Create(msg)
	if tx.Error != nil {
		return false, fmt.Errorf("save message: %w", tx.Error)
	}
	if tx.RowsAffected == 0 {
		// Duplicate msg_id: fetch existing row so caller still has its Seq ID.
		var existing Message
		if err := s.db.WithContext(ctx).Where("msg_id = ?", msg.MsgID).First(&existing).Error; err == nil {
			msg.ID = existing.ID
		}
		return false, nil
	}
	return true, nil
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
