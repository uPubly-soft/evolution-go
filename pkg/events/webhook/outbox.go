package webhook_producer

import (
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
)

// Outbox keeps the messages whose webhook was not delivered yet. WhatsApp already got its ack for them, so without it a
// receiver that is down for longer than the retries, or a crash of this process, loses them.
type Outbox interface {
	Save(url string, body []byte, userID string, nextAttempt time.Time) (id string, err error)
	Delete(id string) error
	Postpone(id string, nextAttempt time.Time) error
	// Due returns the oldest pending deliveries whose time has come.
	Due(now time.Time, limit int) ([]OutboxEntry, error)
	// ReleaseAll makes every delivery due: at startup, whoever was sending them is gone.
	ReleaseAll(now time.Time) error
	// DeleteOlderThan gives up on old deliveries and says how many.
	DeleteOlderThan(createdBefore time.Time) (int64, error)
}

type OutboxEntry struct {
	ID          string    `gorm:"type:uuid;primaryKey"`
	URL         string    `gorm:"not null"`
	UserID      string    `gorm:"not null"`
	Body        []byte    `gorm:"type:bytea;not null"`
	Attempts    int       `gorm:"not null;default:0"`
	CreatedAt   time.Time `gorm:"not null;index"`
	NextAttempt time.Time `gorm:"not null;index"`
}

func (OutboxEntry) TableName() string { return "webhook_outbox" }

type dbOutbox struct{ db *gorm.DB }

func NewOutbox(db *gorm.DB) Outbox { return &dbOutbox{db} }

func (o *dbOutbox) Save(url string, body []byte, userID string, nextAttempt time.Time) (string, error) {
	entry := OutboxEntry{ID: uuid.NewString(), URL: url, UserID: userID, Body: body, CreatedAt: time.Now(), NextAttempt: nextAttempt}
	return entry.ID, o.db.Create(&entry).Error
}

func (o *dbOutbox) Delete(id string) error {
	return o.db.Where("id = ?", id).Delete(&OutboxEntry{}).Error
}

func (o *dbOutbox) Postpone(id string, nextAttempt time.Time) error {
	return o.db.Model(&OutboxEntry{}).Where("id = ?", id).
		Updates(map[string]any{"next_attempt": nextAttempt, "attempts": gorm.Expr("attempts + 1")}).Error
}

func (o *dbOutbox) Due(now time.Time, limit int) (entries []OutboxEntry, err error) {
	err = o.db.Where("next_attempt <= ?", now).Order("next_attempt, created_at").Limit(limit).Find(&entries).Error
	return
}

func (o *dbOutbox) ReleaseAll(now time.Time) error {
	return o.db.Model(&OutboxEntry{}).Where("next_attempt > ?", now).Update("next_attempt", now).Error
}

func (o *dbOutbox) DeleteOlderThan(createdBefore time.Time) (int64, error) {
	res := o.db.Where("created_at < ?", createdBefore).Delete(&OutboxEntry{})
	return res.RowsAffected, res.Error
}
