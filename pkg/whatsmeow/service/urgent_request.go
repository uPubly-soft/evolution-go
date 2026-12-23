package whatsmeow_service

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"unsafe"

	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
)

// requestContentUrgently asks the phone for a message with the push priority WhatsApp Web uses for this request, meant to
// wake a phone that is asleep. whatsmeow sends it with none and has no option for it.
func requestContentUrgently(ctx context.Context, client *whatsmeow.Client, info types.MessageInfo) error {
	request := client.BuildUnavailableMessageRequest(info.Chat, info.Sender, info.ID)
	lock := sendLock(client)
	if lock == nil {
		_, err := client.SendPeerMessage(ctx, request)
		return err
	}
	internals := client.DangerousInternals()
	own := internals.GetOwnID().ToNonAD()
	if own.IsEmpty() {
		return whatsmeow.ErrNotLoggedIn
	}
	lock.Lock()
	defer lock.Unlock()
	id := client.GenerateMessageID()
	node, err := urgentPeerNode(ctx, client, own, id, request)
	if err != nil {
		return err
	}
	response := internals.WaitResponse(id)
	if _, err := internals.SendNodeAndGetData(ctx, *node); err != nil {
		internals.CancelResponse(id, response)
		return err
	}
	select {
	case answer := <-response:
		return refusal(answer)
	case <-ctx.Done():
		internals.CancelResponse(id, response)
		return ctx.Err()
	}
}

// urgentPeerNode encrypts the request for the phone. Call it with the send lock held.
func urgentPeerNode(ctx context.Context, client *whatsmeow.Client, own types.JID, id types.MessageID, request *waE2E.Message) (*waBinary.Node, error) {
	node, err := client.DangerousInternals().PreparePeerMessageNode(ctx, own, id, request, &whatsmeow.MessageDebugTimings{})
	if err != nil {
		return nil, err
	}
	node.Attrs["push_priority"] = "high_force"
	return node, nil
}

// refusal is the error in the server's answer to a sent message, nil when it took it.
func refusal(answer *waBinary.Node) error {
	if answer == nil || answer.Tag != "ack" {
		return fmt.Errorf("disconnected before the server answered")
	}
	if code := answer.AttrGetter().OptionalInt("error"); code != 0 {
		return fmt.Errorf("%w %d", whatsmeow.ErrServerReturnedError, code)
	}
	return nil
}

// sendLock is the lock whatsmeow holds while it sends a message: two at once to the same device break the encryption
// between them, and its internals do not expose it. Nil when an update renamed it; the test fails then.
func sendLock(client *whatsmeow.Client) *sync.Mutex {
	field := reflect.ValueOf(client).Elem().FieldByName("messageSendLock")
	if !field.IsValid() || field.Type() != reflect.TypeFor[sync.Mutex]() {
		return nil
	}
	return (*sync.Mutex)(unsafe.Pointer(field.UnsafeAddr()))
}
