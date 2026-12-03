package message

import (
	"errors"
	"testing"
	"time"

	"go-im/internal/protocol"

	mysqlDriver "github.com/go-sql-driver/mysql"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func TestMySQLStoreDuplicateResolution(t *testing.T) {
	readErr := errors.New("lookup unavailable")
	created := time.UnixMilli(123456)
	for _, tc := range []struct {
		name, sender string
		lookupErr    error
		conflict     bool
	}{
		{name: "same sender", sender: "alice"},
		{name: "different sender", sender: "bob", conflict: true},
		{name: "different case", sender: "Alice", conflict: true},
		{name: "trailing space", sender: "alice ", conflict: true},
		{name: "lookup failure", sender: "alice", lookupErr: readErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := gorm.Open(mysql.New(mysql.Config{DSN: "test@tcp(localhost:3306)/test", SkipInitializeWithVersion: true}), &gorm.Config{
				DisableAutomaticPing: true, SkipDefaultTransaction: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			sqlDB, err := db.DB()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = sqlDB.Close() })
			if err := db.Callback().Create().Replace("gorm:create", func(tx *gorm.DB) {
				if _, upsert := tx.Statement.Clauses["ON CONFLICT"]; !upsert {
					_ = tx.AddError(&mysqlDriver.MySQLError{Number: 1062})
				}
			}); err != nil {
				t.Fatal(err)
			}
			if err := db.Callback().Query().Replace("gorm:query", func(tx *gorm.DB) {
				if tc.lookupErr != nil {
					_ = tx.AddError(tc.lookupErr)
					return
				}
				*tx.Statement.Dest.(*Message) = Message{
					ID: 41, MsgID: "m1", FromUserID: "alice", ChatType: ChatTypeSingle, ToUserID: "carol", Content: "hello", CreatedAt: created,
				}
				tx.RowsAffected = 1
			}); err != nil {
				t.Fatal(err)
			}
			store := NewMySQLStore(db)
			msg := &Message{MsgID: "m1", FromUserID: tc.sender, ChatType: ChatTypeSingle, ToUserID: "carol", Content: "hello"}
			inserted, err := store.SaveIdempotent(t.Context(), msg)
			switch {
			case tc.conflict:
				if !errors.Is(err, ErrMessageIDConflict) || inserted || msg.ID != 0 {
					t.Fatalf("conflict returned inserted=%v, ID=%d, error=%v", inserted, msg.ID, err)
				}
			case tc.lookupErr != nil:
				if !errors.Is(err, tc.lookupErr) || inserted || msg.ID != 0 {
					t.Fatalf("lookup returned inserted=%v, ID=%d, error=%v", inserted, msg.ID, err)
				}
			default:
				if err != nil || inserted || msg.ID != 41 || !msg.CreatedAt.Equal(created) {
					t.Fatalf("retry returned inserted=%v, message=%+v, error=%v", inserted, msg, err)
				}
			}
			if tc.conflict || tc.lookupErr != nil {
				svc := NewService("local", store, nil, nil, nil, nil)
				ack, svcErr := svc.HandleChat(t.Context(), tc.sender, protocol.Packet{
					MsgID: "m1", To: "carol", Content: "hello",
				})
				wantErr := tc.lookupErr
				if tc.conflict {
					wantErr = ErrMessageIDConflict
				}
				if !errors.Is(svcErr, wantErr) || ack != (protocol.Packet{}) {
					t.Fatalf("service returned ACK=%+v, error=%v", ack, svcErr)
				}
			}
		})
	}
}
