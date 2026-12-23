package whatsmeow_service

import (
	"context"
	"sync"
	"time"

	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// contentRetryDelays is when the phone is asked again for a message that came with no content. whatsmeow asks once, on
// arrival; a phone that is off or offline then may answer later.
var contentRetryDelays = []time.Duration{30 * time.Second, 2 * time.Minute, 10 * time.Minute, 30 * time.Minute, 2 * time.Hour}

// isDirectChat tells a chat with one person from groups, status, channels and bots.
func isDirectChat(info types.MessageInfo) bool {
	return !info.IsGroup && (info.Chat.Server == types.DefaultUserServer || info.Chat.Server == types.HiddenUserServer)
}

// announcesLostContent says whether the receiver should know of a message that came with no readable content. "hide" is
// how WhatsApp marks what has nothing to show (a reaction, a vote).
func announcesLostContent(evt *events.UndecryptableMessage) bool {
	return isDirectChat(evt.Info) && evt.DecryptFailMode != events.DecryptFailHide
}

// phoneHasContent: the phone refuses to hand over a view-once message, and a dropped one was never sent.
func phoneHasContent(evt *events.UndecryptableMessage) bool {
	return evt.UnavailableType != events.UnavailableTypeViewOnce && evt.UnavailableType != events.UnavailableTypeSenderDrop
}

// contentWaits holds the messages still waiting for their content, by number and message id.
type contentWaits struct {
	mu      sync.Mutex
	pending map[string]chan struct{}
}

// Shared by the clients of a number: a reconnection replaces the client, not the wait.
var contentRequests = &contentWaits{pending: map[string]chan struct{}{}}

// start returns the channel closed when the content arrives, or false when the message is already being waited for.
func (c *contentWaits) start(userID, id string) (<-chan struct{}, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := userID + "|" + id
	if _, waiting := c.pending[key]; waiting {
		return nil, false
	}
	done := make(chan struct{})
	c.pending[key] = done
	return done, true
}

// arrived ends the wait; for a message nobody waits for it does nothing.
func (c *contentWaits) arrived(userID, id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := userID + "|" + id
	if done, waiting := c.pending[key]; waiting {
		close(done)
		delete(c.pending, key)
	}
}

// askUntilItArrives calls ask after each delay until the content arrives. It reports whether it did.
func (c *contentWaits) askUntilItArrives(userID, id string, delays []time.Duration, ask func(attempt int)) bool {
	done, ok := c.start(userID, id)
	if !ok {
		return false
	}
	defer c.arrived(userID, id)
	for i, delay := range delays {
		timer := time.NewTimer(delay)
		select {
		case <-done:
			timer.Stop()
			return true
		case <-timer.C:
			ask(i + 1)
		}
	}
	return false
}

// keepAskingForContent asks the phone again, with the client the number has at that moment.
func (mycli *MyClient) keepAskingForContent(info types.MessageInfo) {
	log := mycli.loggerWrapper.GetLogger(mycli.userID)
	go func() {
		contentRequests.askUntilItArrives(mycli.userID, info.ID, contentRetryDelays, func(attempt int) {
			ClientMapsMu.RLock()
			client := mycli.clientPointer[mycli.userID]
			ClientMapsMu.RUnlock()
			if client == nil || !client.IsLoggedIn() {
				log.LogWarn("[%s] Message %s still has no content and the number is not connected (attempt %d)", mycli.userID, info.ID, attempt)
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if _, err := client.SendPeerMessage(ctx, client.BuildUnavailableMessageRequest(info.Chat, info.Sender, info.ID)); err != nil {
				log.LogWarn("[%s] Could not ask the phone again for message %s (attempt %d): %v", mycli.userID, info.ID, attempt, err)
				return
			}
			log.LogWarn("[%s] Message %s still has no content, asked the phone again (attempt %d)", mycli.userID, info.ID, attempt)
		})
	}()
}
