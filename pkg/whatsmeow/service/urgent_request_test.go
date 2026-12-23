package whatsmeow_service

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"go.mau.fi/libsignal/ecc"
	"go.mau.fi/libsignal/keys/identity"
	"go.mau.fi/libsignal/keys/prekey"
	"go.mau.fi/libsignal/util/optional"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/keys"
	_ "modernc.org/sqlite"
)

var (
	ownPhone = types.NewJID("5562900000000", types.DefaultUserServer)
	ownLID   = types.NewJID("168827413360838", types.HiddenUserServer)
)

// pairedClient is a client with a real store and an encryption session with its phone, not connected.
func pairedClient(t *testing.T) *whatsmeow.Client {
	t.Helper()
	ctx := context.Background()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "wa.db")+"?_pragma=foreign_keys(1)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	container := sqlstore.NewWithDB(db, "sqlite", nil)
	if err := container.Upgrade(ctx); err != nil {
		t.Fatal(err)
	}
	device := container.NewDevice()
	jid := ownPhone
	jid.Device = 7
	device.ID, device.LID = &jid, ownLID
	device.Account = &waAdv.ADVSignedDeviceIdentity{Details: []byte{}, AccountSignature: make([]byte, 64), AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64)}
	if err := device.Save(ctx); err != nil {
		t.Fatal(err)
	}
	if err := device.LIDs.PutLIDMapping(ctx, ownLID, ownPhone); err != nil {
		t.Fatal(err)
	}
	client := whatsmeow.NewClient(device, nil)

	phone := keys.NewKeyPair()
	signed := phone.CreateSignedPreKey(1)
	bundle := prekey.NewBundle(1, 0, optional.NewEmptyUint32(), signed.KeyID, nil,
		ecc.NewDjbECPublicKey(*signed.Pub), *signed.Signature, identity.NewKey(ecc.NewDjbECPublicKey(*phone.Pub)))
	if _, _, err := client.DangerousInternals().EncryptMessageForDevice(ctx, []byte("hi"), ownLID, bundle, nil, nil); err != nil {
		t.Fatal(err)
	}
	return client
}

func TestRequestToThePhoneCarriesTheHighestPriority(t *testing.T) {
	client := pairedClient(t)
	node, err := urgentPeerNode(context.Background(), client, ownPhone, "REQ1", client.BuildUnavailableMessageRequest(customerLID, customerLID, "AC9B"))
	if err != nil {
		t.Fatal(err)
	}
	if node.Attrs["push_priority"] != "high_force" || node.Attrs["category"] != "peer" || node.Attrs["to"] != ownPhone || node.Attrs["id"] != "REQ1" {
		t.Fatalf("attrs=%v", node.Attrs)
	}
	if _, ok := node.GetOptionalChildByTag("enc"); !ok {
		t.Fatal("the request is not encrypted")
	}
}

// Fails when whatsmeow renames its lock or stops holding it to send: urgent requests would then race with replies.
func TestWhatsmeowSendsUnderTheLockWeTake(t *testing.T) {
	client := pairedClient(t)
	lock := sendLock(client)
	if lock == nil {
		t.Fatal("whatsmeow no longer has messageSendLock")
	}
	lock.Lock()
	done := make(chan error, 1)
	go func() {
		_, err := client.SendPeerMessage(context.Background(), client.BuildUnavailableMessageRequest(customerLID, customerLID, "AC9B"))
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("sent without the lock: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	lock.Unlock()
	if err := <-done; !errors.Is(err, whatsmeow.ErrNotConnected) {
		t.Fatalf("err=%v", err)
	}
}

func TestAFailedUrgentRequestReleasesTheLock(t *testing.T) {
	client := pairedClient(t)
	if err := requestContentUrgently(context.Background(), client, types.MessageInfo{ID: "AC9B", MessageSource: types.MessageSource{Chat: customerLID, Sender: customerLID}}); !errors.Is(err, whatsmeow.ErrNotConnected) {
		t.Fatalf("err=%v", err)
	}
	if !sendLock(client).TryLock() {
		t.Fatal("the lock stayed taken: the number could not send anything else")
	}
	if err := requestContentUrgently(context.Background(), whatsmeow.NewClient(&store.Device{}, nil), types.MessageInfo{}); !errors.Is(err, whatsmeow.ErrNotLoggedIn) {
		t.Fatalf("err=%v", err)
	}
}

func TestServerAnswerToTheRequest(t *testing.T) {
	for name, c := range map[string]struct {
		answer *waBinary.Node
		ok     bool
	}{
		"taken":        {&waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"t": "1"}}, true},
		"refused":      {&waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"error": "479"}}, false},
		"disconnected": {&waBinary.Node{Tag: "stream:error"}, false},
		"closed":       {nil, false},
	} {
		if err := refusal(c.answer); (err == nil) != c.ok {
			t.Errorf("%s: err=%v", name, err)
		}
	}
}
