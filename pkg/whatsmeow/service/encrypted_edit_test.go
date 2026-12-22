package whatsmeow_service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/gcmutil"
	"go.mau.fi/whatsmeow/util/hkdfutil"
	"google.golang.org/protobuf/proto"
)

const editedID = "3EB0EDITED"

var (
	customerLID   = types.NewJID("64554063134750", types.HiddenUserServer)
	customerPhone = types.NewJID("5562999990000", types.DefaultUserServer)
	originalKey   = bytes.Repeat([]byte{7}, 32)
)

// oneSecret keeps the secret of the edited message, as whatsmeow stored it when that message arrived.
type oneSecret struct{ store.MsgSecretStore }

func (oneSecret) GetMessageSecret(_ context.Context, _, sender types.JID, id types.MessageID) ([]byte, types.JID, error) {
	if id != editedID {
		return nil, types.EmptyJID, nil
	}
	return originalKey, sender, nil
}

func clientWithSecret() *whatsmeow.Client {
	return whatsmeow.NewClient(&store.Device{MsgSecrets: oneSecret{}}, nil)
}

// encryptedEdit encrypts as WhatsApp does: the key comes from the secret of the original message and the sender's JID.
func encryptedEdit(t *testing.T, plain *waE2E.Message, change func(*waE2E.SecretEncryptedMessage)) *events.Message {
	t.Helper()
	payload, err := proto.Marshal(plain)
	if err != nil {
		t.Fatal(err)
	}
	info := editedID + customerLID.String() + customerLID.String() + string(whatsmeow.EncSecretMessageEdit)
	iv := bytes.Repeat([]byte{1}, 12)
	sealed, err := gcmutil.Encrypt(hkdfutil.SHA256(originalKey, nil, []byte(info), 32), iv, payload, nil)
	if err != nil {
		t.Fatal(err)
	}
	secret := &waE2E.SecretEncryptedMessage{
		TargetMessageKey: &waCommon.MessageKey{ID: proto.String(editedID), FromMe: proto.Bool(true), RemoteJID: proto.String("1@lid")},
		EncPayload:       sealed,
		EncIV:            iv,
		SecretEncType:    waE2E.SecretEncryptedMessage_MESSAGE_EDIT.Enum(),
	}
	if change != nil {
		change(secret)
	}
	return &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: customerLID, Sender: customerLID, SenderAlt: customerPhone},
			ID:            "3EB0ENVELOPE",
			Timestamp:     time.UnixMilli(1797900000000),
		},
		Message: &waE2E.Message{SecretEncryptedMessage: secret},
	}
}

func text(value string) *waE2E.Message { return &waE2E.Message{Conversation: proto.String(value)} }

func protocolEdit(id string, content *waE2E.Message, at int64) *waE2E.Message {
	return &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Key:           &waCommon.MessageKey{ID: proto.String(id), FromMe: proto.Bool(true)},
		Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
		EditedMessage: content,
		TimestampMS:   proto.Int64(at),
	}}
}

func TestOpenEncryptedEditBecomesThePlainEdit(t *testing.T) {
	shapes := map[string]struct {
		plain *waE2E.Message
		at    int64
	}{
		"protocol message": {protocolEdit(editedID, text("Setor Sul"), 1797900005000), 1797900005000},
		"inside editedMessage": {&waE2E.Message{EditedMessage: &waE2E.FutureProofMessage{
			Message: protocolEdit(editedID, text("Setor Sul"), 1797900005000),
		}}, 1797900005000},
		"content alone":             {text("Setor Sul"), 1797900000000},
		"another id written inside": {protocolEdit("3EB0OTHER", text("Setor Sul"), 1797900005000), 1797900005000},
	}
	for name, shape := range shapes {
		t.Run(name, func(t *testing.T) {
			evt := encryptedEdit(t, shape.plain, nil)
			opened, err := openEncryptedEdit(context.Background(), evt, clientWithSecret())
			if err != nil || !opened {
				t.Fatalf("opened = %v, err = %v", opened, err)
			}

			// What the webhook carries, by the names Zaplier reads (webhook-handler.service.ts, messageAction).
			raw, err := json.Marshal(evt)
			if err != nil {
				t.Fatal(err)
			}
			var sent struct {
				Message struct {
					SecretEncryptedMessage any `json:"secretEncryptedMessage"`
					ProtocolMessage        struct {
						Key           struct{ ID string }
						Type          int                           `json:"type"`
						TimestampMS   int64                         `json:"timestampMS"`
						EditedMessage struct{ Conversation string } `json:"editedMessage"`
					} `json:"protocolMessage"`
				}
			}
			if err := json.Unmarshal(raw, &sent); err != nil {
				t.Fatal(err)
			}
			got := sent.Message.ProtocolMessage
			if got.Key.ID != editedID || got.Type != 14 || got.EditedMessage.Conversation != "Setor Sul" || got.TimestampMS != shape.at || sent.Message.SecretEncryptedMessage != nil {
				t.Fatalf("webhook message = %+v", sent.Message)
			}
		})
	}
}

func TestOpenEncryptedEditLeavesWhatItCannotOpen(t *testing.T) {
	edit := protocolEdit(editedID, text("novo"), 1)
	cases := map[string]struct {
		evt  *events.Message
		want error
	}{
		"the original came before we connected": {encryptedEdit(t, edit, func(s *waE2E.SecretEncryptedMessage) { s.TargetMessageKey.ID = proto.String("3EB0UNKNOWN") }), whatsmeow.ErrOriginalMessageSecretNotFound},
		"no target":                             {encryptedEdit(t, edit, func(s *waE2E.SecretEncryptedMessage) { s.TargetMessageKey = nil }), errEditWithoutTarget},
		"a message of someone else":             {encryptedEdit(t, edit, func(s *waE2E.SecretEncryptedMessage) { s.TargetMessageKey.FromMe = proto.Bool(false) }), errEditOfOthers},
		"tampered":                              {encryptedEdit(t, edit, func(s *waE2E.SecretEncryptedMessage) { s.EncPayload[0] ^= 1 }), nil},
		"no new content":                        {encryptedEdit(t, protocolEdit(editedID, nil, 1), nil), errEditWithoutContent},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			before := c.evt.Message
			opened, err := openEncryptedEdit(context.Background(), c.evt, clientWithSecret())
			if opened || err == nil || (c.want != nil && !errors.Is(err, c.want)) {
				t.Fatalf("opened = %v, err = %v, want %v", opened, err, c.want)
			}
			if c.evt.Message != before || c.evt.IsEdit {
				t.Fatal("the message was changed")
			}
		})
	}
}

func TestOpenEncryptedEditIgnoresOtherMessages(t *testing.T) {
	poll := encryptedEdit(t, text("x"), func(s *waE2E.SecretEncryptedMessage) {
		s.SecretEncType = waE2E.SecretEncryptedMessage_POLL_EDIT.Enum()
	})
	for name, evt := range map[string]*events.Message{"text": {Message: text("oi")}, "nothing": {}, "poll edit": poll} {
		if opened, err := openEncryptedEdit(context.Background(), evt, clientWithSecret()); opened || err != nil {
			t.Fatalf("%s: opened = %v, err = %v", name, opened, err)
		}
	}
}

// Why the handler opens the edit before it swaps the @lid for the phone number.
func TestOpenEncryptedEditNeedsTheSenderAsItCame(t *testing.T) {
	evt := encryptedEdit(t, protocolEdit(editedID, text("novo"), 1), nil)
	evt.Info.Sender, evt.Info.SenderAlt, evt.Info.Chat = customerPhone, customerLID, customerPhone
	if opened, err := openEncryptedEdit(context.Background(), evt, clientWithSecret()); opened || err == nil {
		t.Fatalf("opened = %v, err = %v", opened, err)
	}
}
