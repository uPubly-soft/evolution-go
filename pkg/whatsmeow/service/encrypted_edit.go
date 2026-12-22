package whatsmeow_service

import (
	"context"
	"errors"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// secretMessageDecrypter is satisfied by *whatsmeow.Client.
type secretMessageDecrypter interface {
	DecryptSecretEncryptedMessage(ctx context.Context, evt *events.Message) (*waE2E.Message, error)
}

var (
	errEditWithoutTarget  = errors.New("encrypted edit without the id of the edited message")
	errEditOfOthers       = errors.New("encrypted edit of a message its sender did not write")
	errEditWithoutContent = errors.New("encrypted edit without new content")
)

// openEncryptedEdit turns an edit that WhatsApp sent encrypted (secretEncryptedMessage, MESSAGE_EDIT) into the plain edit
// the webhook always had: a protocolMessage with the id of the edited message and its new content. Any other message is
// left as it is, and so is an edit that cannot be opened, with the reason as the error.
//
// The key is derived from the sender's JID exactly as it came: call it before the handler swaps @lid for the phone number.
func openEncryptedEdit(ctx context.Context, evt *events.Message, decrypter secretMessageDecrypter) (bool, error) {
	secret := evt.Message.GetSecretEncryptedMessage()
	if secret == nil || secret.GetSecretEncType() != waE2E.SecretEncryptedMessage_MESSAGE_EDIT {
		return false, nil
	}
	key := secret.GetTargetMessageKey()
	if key.GetID() == "" {
		return false, errEditWithoutTarget
	}
	// The key is written from the sender's side: people edit only their own messages.
	if !key.GetFromMe() {
		return false, errEditOfOthers
	}
	opened, err := decrypter.DecryptSecretEncryptedMessage(ctx, evt)
	if err != nil {
		return false, err
	}

	// The new content comes inside a protocolMessage or on its own.
	if inner := opened.GetEditedMessage().GetMessage(); inner != nil {
		opened = inner
	}
	content, editedAt := opened, evt.Info.Timestamp.UnixMilli()
	if protocol := opened.GetProtocolMessage(); protocol != nil {
		content = protocol.GetEditedMessage()
		if at := protocol.GetTimestampMS(); at > 0 {
			editedAt = at
		}
	}
	if content == nil {
		return false, errEditWithoutContent
	}

	// The id is the one of the envelope, which the decryption is tied to, never one written inside.
	evt.Message = &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Key:           key,
		Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
		EditedMessage: content,
		TimestampMS:   proto.Int64(editedAt),
	}}
	evt.IsEdit = true
	return true, nil
}
