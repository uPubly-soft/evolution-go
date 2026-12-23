package whatsmeow_service

import (
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

func undecryptable(chat types.JID, kind events.UnavailableType, mode events.DecryptFailMode) *events.UndecryptableMessage {
	return &events.UndecryptableMessage{
		Info:            types.MessageInfo{ID: "AC9B", MessageSource: types.MessageSource{Chat: chat, Sender: customerLID, IsGroup: chat.Server == types.GroupServer}},
		IsUnavailable:   true,
		UnavailableType: kind,
		DecryptFailMode: mode,
	}
}

func TestWhichMessagesWithoutContentAreAnnounced(t *testing.T) {
	group := types.NewJID("120363", types.GroupServer)
	for name, c := range map[string]struct {
		evt       *events.UndecryptableMessage
		announced bool
		asked     bool
	}{
		"customer by lid":   {undecryptable(customerLID, "", ""), true, true},
		"customer by phone": {undecryptable(customerPhone, "", ""), true, true},
		"view once":         {undecryptable(customerLID, events.UnavailableTypeViewOnce, ""), true, false},
		"dropped by sender": {undecryptable(customerLID, events.UnavailableTypeSenderDrop, ""), true, false},
		"hosted business":   {undecryptable(customerLID, "hosted_unavailable_fanout", ""), true, false},
		"unknown kind":      {undecryptable(customerLID, "something_new", ""), true, true},
		"nothing to show":   {undecryptable(customerLID, "", events.DecryptFailHide), false, true},
		"group":             {undecryptable(group, "", ""), false, true},
		"status":            {undecryptable(types.StatusBroadcastJID, "", ""), false, true},
		"channel":           {undecryptable(types.NewJID("1", types.NewsletterServer), "", ""), false, true},
	} {
		if got := announcesLostContent(c.evt); got != c.announced {
			t.Errorf("%s: announced=%v", name, got)
		}
		if got := phoneHasContent(c.evt); got != c.asked {
			t.Errorf("%s: asked=%v", name, got)
		}
	}
}

// What the receiver tells an announcement by: the Info of any message, IsUnavailable, and no Message.
func TestShapeOfTheAnnouncement(t *testing.T) {
	evt := undecryptable(customerLID, "", "")
	evt.Info.SenderAlt = customerPhone
	raw, err := json.Marshal(evt)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	info := got["Info"].(map[string]any)
	if _, has := got["Message"]; has || got["IsUnavailable"] != true || got["UnavailableType"] != "" || info["ID"] != "AC9B" || info["SenderAlt"] != customerPhone.String() {
		t.Fatalf("unexpected shape: %s", raw)
	}
}

func newWaits() *contentWaits { return &contentWaits{pending: map[string]chan struct{}{}} }

func TestAsksThePhoneAgainUntilTheContentArrives(t *testing.T) {
	waits := newWaits()
	var asked atomic.Int32
	delays := []time.Duration{time.Millisecond, time.Millisecond, time.Hour}
	result := make(chan bool, 1)
	second := make(chan struct{})
	go func() {
		result <- waits.askUntilItArrives("n1", "A", delays, func(attempt int) {
			asked.Add(1)
			if attempt == 2 {
				close(second)
			}
		})
	}()
	<-second
	waits.arrived("n2", "A") // the same id on another number is another message
	select {
	case <-result:
		t.Fatal("stopped for a message of another number")
	case <-time.After(20 * time.Millisecond):
	}
	waits.arrived("n1", "A")
	select {
	case arrived := <-result:
		if !arrived || asked.Load() != 2 {
			t.Fatalf("arrived=%v asked=%d", arrived, asked.Load())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("did not stop when the content arrived")
	}
	if len(waits.pending) != 0 {
		t.Fatal("the wait was not removed")
	}
}

func TestStopsAskingAfterTheLastDelay(t *testing.T) {
	waits := newWaits()
	asked := 0
	if waits.askUntilItArrives("n1", "A", []time.Duration{0, 0, 0}, func(int) { asked++ }) || asked != 3 || len(waits.pending) != 0 {
		t.Fatalf("asked=%d pending=%d", asked, len(waits.pending))
	}
}

func TestAnAnnouncementRepeatedDoesNotAskTwice(t *testing.T) {
	waits := newWaits()
	if _, ok := waits.start("n1", "A"); !ok {
		t.Fatal("first announcement must wait")
	}
	if waits.askUntilItArrives("n1", "A", []time.Duration{0}, func(int) { t.Fatal("asked twice") }) {
		t.Fatal("nothing arrived")
	}
	waits.arrived("n1", "A")
	waits.arrived("n1", "A") // a repeated delivery must not panic
}
