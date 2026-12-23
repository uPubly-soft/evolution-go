package whatsmeow_service

import (
	"context"

	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// phoneByLID is satisfied by whatsmeow's store.LIDStore.
type phoneByLID interface {
	GetPNForLID(ctx context.Context, lid types.JID) (types.JID, error)
}

// fillPhoneFromLID puts the phone number on a message of a direct chat that came only with the @lid. A message the phone
// sends again (after "unavailable message") is built from its stored copy, which has no SenderAlt or RecipientAlt, and
// whoever reads the webhook cannot tell whose it is. WhatsApp gave the pair when it announced the message, so it is
// already stored. Returns false when there was nothing to fill or the pair is not known.
func fillPhoneFromLID(ctx context.Context, evt *events.Message, phones phoneByLID) (bool, error) {
	chat := evt.Info.Chat
	if chat.Server != types.HiddenUserServer {
		return false, nil
	}
	alt := &evt.Info.SenderAlt
	if evt.Info.IsFromMe {
		alt = &evt.Info.RecipientAlt
	}
	if !alt.IsEmpty() {
		return false, nil
	}
	phone, err := phones.GetPNForLID(ctx, chat.ToNonAD())
	if err != nil || phone.IsEmpty() {
		return false, err
	}
	*alt = phone.ToNonAD()
	return true, nil
}
