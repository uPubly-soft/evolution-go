package whatsmeow_service

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

func TestPairingWindowLastsAsLongAsTheQRCodes(t *testing.T) {
	now := time.Now()
	var p pairingState
	if p.left(now) != 0 {
		t.Fatal("no window before the first QR event")
	}
	p.open(6, now)
	if got := p.left(now); got != 160*time.Second {
		t.Fatalf("got %s, want 160s", got)
	}
	if got := p.left(now.Add(3 * time.Minute)); got != 0 {
		t.Fatalf("a closed window has nothing left, got %s", got)
	}
}

func pairingService(client *MyClient) whatsmeowService {
	return whatsmeowService{myClientPointer: map[string]*MyClient{"n1": client}}
}

func newPairingClient(id *types.JID) *MyClient {
	return &MyClient{userID: "n1", WAClient: whatsmeow.NewClient(&store.Device{ID: id}, nil)}
}

func TestPendingPairingCode(t *testing.T) {
	mycli := newPairingClient(nil)
	w := pairingService(mycli)

	if _, asked := w.PendingPairingCode("n1"); asked {
		t.Fatal("a number shown as QR is not being linked by code")
	}
	mycli.pairing.set("5511999990000", "ABCD-1234")
	if code, asked := w.PendingPairingCode("n1"); !asked || code != "ABCD-1234" {
		t.Fatalf("got %q, %v", code, asked)
	}
	mycli.pairing.dropCode()
	if code, asked := w.PendingPairingCode("n1"); !asked || code != "" {
		t.Fatalf("a dead code must read as asked and empty, got %q, %v", code, asked)
	}
	if _, asked := w.PendingPairingCode("other"); asked {
		t.Fatal("an instance with no client has no code")
	}
}

// Asking for a code on a connected number must never touch its session.
func TestPairingRefusesALinkedNumber(t *testing.T) {
	jid := types.NewJID("5511999990000", types.DefaultUserServer)
	mycli := newPairingClient(&jid)
	w := pairingService(mycli)
	if _, err := w.PairWithCode(context.Background(), "n1", "5511999990000"); !errors.Is(err, ErrAlreadyPaired) {
		t.Fatalf("got %v", err)
	}
	if mycli.renewing.Load() || w.pairingClient("n1") != mycli {
		t.Fatal("the linked client was replaced")
	}
}

func TestDeadSocketIsRestartedOnlyAfterRepeatedSilence(t *testing.T) {
	now := time.Now()
	for name, c := range map[string]struct {
		errors int
		silent time.Duration
		dead   bool
	}{
		"one lost answer":              {1, 40 * time.Second, false},
		"few errors in a long silence": {2, 5 * time.Minute, false},
		"three errors, short silence":  {3, 90 * time.Second, false},
		"three errors, two minutes":    {3, 121 * time.Second, true},
	} {
		evt := &events.KeepAliveTimeout{ErrorCount: c.errors, LastSuccess: now.Add(-c.silent)}
		if got := isSocketDead(evt, now); got != c.dead {
			t.Errorf("%s: got %v, want %v", name, got, c.dead)
		}
	}
}

func TestSentMessagesSurviveARestart(t *testing.T) {
	client := whatsmeow.NewClient(&store.Device{}, nil)
	applyClientDefaults(client)
	if !client.UseRetryMessageStore {
		t.Fatal("sent messages are kept only in memory")
	}
}
