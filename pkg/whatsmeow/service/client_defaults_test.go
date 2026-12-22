package whatsmeow_service

import (
	"testing"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
)

// Leads were lost between 2026-11-25 and 2026-12-22: a whatsmeow update made the phone re-request opt-in, and messages
// that arrived with no content were never asked for again.
func TestClientAsksThePhoneForMessagesThatArriveWithoutContent(t *testing.T) {
	client := whatsmeow.NewClient(&store.Device{}, nil)
	applyClientDefaults(client)
	if !client.AutomaticMessageRerequestFromPhone {
		t.Fatal("messages with no content are not requested from the phone")
	}
}
