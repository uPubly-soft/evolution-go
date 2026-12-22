package send_service

import (
	"testing"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

func TestReplyButtonsReachThePhoneButNotTheLibrary(t *testing.T) {
	msg := &waE2E.Message{
		DocumentWithCaptionMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{
			ButtonsMessage: &waE2E.ButtonsMessage{ContentText: proto.String("Quer visitar?")},
		}},
		MessageContextInfo: &waE2E.MessageContextInfo{MessageSecret: []byte("secret")},
	}
	sent, err := hideReplyButtons(msg)
	if err != nil {
		t.Fatal(err)
	}
	// whatsmeow adds its own <biz> node when it sees ButtonsMessage here, next to the one we send.
	// (UnwrapMessage writes in the message it reads, so it gets a copy.)
	if events.UnwrapMessage(proto.Clone(sent).(*waE2E.Message)).ButtonsMessage != nil {
		t.Fatal("whatsmeow still sees the buttons and would add a second <biz> node")
	}

	wire, err := proto.Marshal(sent)
	if err != nil {
		t.Fatal(err)
	}
	received := &waE2E.Message{}
	if err := proto.Unmarshal(wire, received); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(received, msg) {
		t.Fatalf("the phone would receive another message: %v", received)
	}
	if msg.DocumentWithCaptionMessage.Message.ButtonsMessage == nil {
		t.Fatal("the original message, used in the webhook, lost its buttons")
	}
}

func TestOtherMessagesAreSentAsTheyAre(t *testing.T) {
	list := &waE2E.Message{DocumentWithCaptionMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{ListMessage: &waE2E.ListMessage{}}}}
	for _, msg := range []*waE2E.Message{{Conversation: proto.String("oi")}, list} {
		if sent, err := hideReplyButtons(msg); err != nil || sent != msg {
			t.Fatalf("expected the same message, got %v, %v", sent, err)
		}
	}
}
