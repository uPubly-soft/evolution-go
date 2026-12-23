package whatsmeow_service

import (
	"context"
	"errors"
	"testing"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

type knownPhones struct {
	pairs map[types.JID]types.JID
	err   error
}

func (k knownPhones) GetPNForLID(_ context.Context, lid types.JID) (types.JID, error) {
	return k.pairs[lid], k.err
}

var customerPair = knownPhones{pairs: map[types.JID]types.JID{customerLID: customerPhone}}

// resentByPhone is the event whatsmeow builds from the answer to a placeholder resend request.
func resentByPhone(t *testing.T, chat types.JID, fromMe bool) *events.Message {
	t.Helper()
	ownLID := types.NewJID("168827413360838", types.HiddenUserServer)
	client := whatsmeow.NewClient(&store.Device{LID: ownLID}, nil)
	evt, err := client.ParseWebMessage(types.EmptyJID, &waWeb.WebMessageInfo{
		Key:     &waCommon.MessageKey{ID: proto.String("AC9B"), FromMe: proto.Bool(fromMe), RemoteJID: proto.String(chat.String())},
		Message: &waE2E.Message{Conversation: proto.String("Olá! Posso ter mais informações?")},
	})
	if err != nil {
		t.Fatal(err)
	}
	return evt
}

func TestResentMessageGetsTheCustomersPhone(t *testing.T) {
	evt := resentByPhone(t, customerLID, false)
	if !evt.Info.SenderAlt.IsEmpty() {
		t.Fatalf("whatsmeow now fills SenderAlt (%s): fillPhoneFromLID may no longer be needed", evt.Info.SenderAlt)
	}
	filled, err := fillPhoneFromLID(context.Background(), &evt.Info, customerPair)
	if err != nil || !filled {
		t.Fatalf("filled=%v err=%v", filled, err)
	}
	if evt.Info.SenderAlt != customerPhone || evt.Info.Sender != customerLID || evt.Info.Chat != customerLID {
		t.Fatalf("got sender %s alt %s chat %s", evt.Info.Sender, evt.Info.SenderAlt, evt.Info.Chat)
	}
}

func TestResentMessageOfTheAccountGetsTheRecipientsPhone(t *testing.T) {
	evt := resentByPhone(t, customerLID, true)
	if filled, err := fillPhoneFromLID(context.Background(), &evt.Info, customerPair); err != nil || !filled {
		t.Fatalf("filled=%v err=%v", filled, err)
	}
	// SenderAlt is the account itself: the customer's phone there would make our message look like theirs.
	if evt.Info.RecipientAlt != customerPhone || !evt.Info.SenderAlt.IsEmpty() {
		t.Fatalf("got recipient alt %s sender alt %s", evt.Info.RecipientAlt, evt.Info.SenderAlt)
	}
}

func TestPhoneIsLeftAsItCame(t *testing.T) {
	other := types.NewJID("5562988887777", types.DefaultUserServer)
	withAlt := resentByPhone(t, customerLID, false)
	withAlt.Info.SenderAlt = other
	group := &events.Message{Info: types.MessageInfo{MessageSource: types.MessageSource{
		Chat: types.NewJID("120363", types.GroupServer), Sender: customerLID, IsGroup: true,
	}}}
	failure := errors.New("database down")

	for name, c := range map[string]struct {
		evt    *events.Message
		phones knownPhones
		want   types.JID
		err    error
	}{
		"phone already there": {withAlt, customerPair, other, nil},
		"chat by phone":       {resentByPhone(t, customerPhone, false), customerPair, types.EmptyJID, nil},
		"group":               {group, customerPair, types.EmptyJID, nil},
		"unknown pair":        {resentByPhone(t, customerLID, false), knownPhones{}, types.EmptyJID, nil},
		"store failure":       {resentByPhone(t, customerLID, false), knownPhones{err: failure}, types.EmptyJID, failure},
	} {
		t.Run(name, func(t *testing.T) {
			filled, err := fillPhoneFromLID(context.Background(), &c.evt.Info, c.phones)
			if filled || !errors.Is(err, c.err) || c.evt.Info.SenderAlt != c.want {
				t.Fatalf("filled=%v err=%v alt=%s", filled, err, c.evt.Info.SenderAlt)
			}
		})
	}
}
