package webhook_producer

import (
	"context"
	"time"
)

const (
	webhookTimeout = 60 * time.Second
	// Longer than the first round of retries (5 attempts of up to webhookTimeout, 30s apart), which owns the delivery until then.
	outboxFirstRound = 10 * time.Minute
	outboxInterval   = 30 * time.Second
	outboxBatch      = 20
	outboxKeep       = 3 * 24 * time.Hour
	outboxMaxWait    = 30 * time.Minute
)

// OutboxRunner is a producer that can keep messages on disk until they are delivered.
type OutboxRunner interface {
	UseOutbox(outbox Outbox)
	RunOutbox(ctx context.Context)
}

// UseOutbox keeps every message on disk until its webhook is delivered. Call it before the first Produce.
func (p *webhookProducer) UseOutbox(outbox Outbox) { p.outbox = outbox }

// RunOutbox delivers what the first round of retries, or a process that died, left behind. It returns when ctx ends.
func (p *webhookProducer) RunOutbox(ctx context.Context) {
	if err := p.outbox.ReleaseAll(time.Now()); err != nil {
		p.loggerWrapper.GetLogger("").LogError("[OUTBOX] could not release the pending deliveries: %v", err)
	}
	ticker := time.NewTicker(outboxInterval)
	defer ticker.Stop()
	for {
		p.deliverDue(ctx, time.Now())
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (p *webhookProducer) deliverDue(ctx context.Context, now time.Time) {
	log := p.loggerWrapper.GetLogger("")
	if lost, err := p.outbox.DeleteOlderThan(now.Add(-outboxKeep)); err != nil {
		log.LogError("[OUTBOX] could not remove old deliveries: %v", err)
	} else if lost > 0 {
		log.LogError("[OUTBOX] MESSAGES LOST: %d webhooks not delivered in %v", lost, outboxKeep)
	}
	entries, err := p.outbox.Due(now, outboxBatch)
	if err != nil {
		log.LogError("[OUTBOX] could not read the pending deliveries: %v", err)
		return
	}
	// A receiver that just failed is not asked again in the same pass.
	down := map[string]bool{}
	for _, entry := range entries {
		if ctx.Err() != nil {
			return
		}
		if down[entry.URL] {
			continue
		}
		if err, _, _ := p.sendWebhook(entry.URL, entry.Body, entry.UserID); err != nil {
			down[entry.URL] = true
			log.LogError("[OUTBOX] [%s] message still not delivered, attempt %d, waiting since %s: %v", entry.UserID, entry.Attempts+1, entry.CreatedAt.Format(time.RFC3339), err)
			if err := p.outbox.Postpone(entry.ID, time.Now().Add(outboxWait(entry.Attempts))); err != nil {
				log.LogError("[OUTBOX] could not postpone a delivery: %v", err)
			}
			continue
		}
		log.LogInfo("[OUTBOX] [%s] message delivered after waiting since %s", entry.UserID, entry.CreatedAt.Format(time.RFC3339))
		p.forget(entry.ID, entry.UserID)
	}
}

func outboxWait(attempts int) time.Duration {
	if attempts > 5 {
		return outboxMaxWait
	}
	return min(time.Minute<<attempts, outboxMaxWait)
}

func (p *webhookProducer) forget(id, userID string) {
	if id == "" {
		return
	}
	// A row that stays is delivered again, and the receiver knows the message by its id.
	if err := p.outbox.Delete(id); err != nil {
		p.loggerWrapper.GetLogger(userID).LogWarn("[%s] [OUTBOX] could not remove a delivered message: %v", userID, err)
	}
}
