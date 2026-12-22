package whatsmeow_service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
)

// Linking a number with an 8-character code instead of the QR. The code lives in the same socket that shows the QR
// codes, and WhatsApp closes that socket when they run out, so a code is only worth what is left of that window.

const (
	firstQRLife = 60 * time.Second
	nextQRLife  = 20 * time.Second
	// A person needs time to open the phone and type the code: with less than this left, a new window is opened.
	minPairingTime = 90 * time.Second
	pairingDisplay = "Chrome (Linux)"
)

var (
	// ErrAlreadyPaired answers a pairing request for a number that is already linked.
	ErrAlreadyPaired = errors.New("instance is already authenticated")
	errNoQRWindow    = errors.New("WhatsApp did not open a pairing session in time")
)

// PairingCode is a code to type in the phone and how long it is good for.
type PairingCode struct {
	Code      string
	ExpiresIn time.Duration
}

// pairingState is the code pairing of one client; the zero value means no code was asked for.
type pairingState struct {
	mu       sync.Mutex
	deadline time.Time // when the QR codes, and the socket with them, run out
	phone    string
	code     string // empty after a phone was set: the code died and the person has to ask for another
}

func qrLife(index int) time.Duration {
	if index == 0 {
		return firstQRLife
	}
	return nextQRLife
}

func (p *pairingState) open(codes int, now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.deadline = now
	for i := 0; i < codes; i++ {
		p.deadline = p.deadline.Add(qrLife(i))
	}
}

func (p *pairingState) left(now time.Time) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.deadline.IsZero() {
		return 0
	}
	return max(0, p.deadline.Sub(now))
}

func (p *pairingState) set(phone, code string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.phone, p.code = phone, code
}

// dropCode keeps the phone and forgets its code: the person has to ask for another.
func (p *pairingState) dropCode() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.code = ""
}

func (p *pairingState) current() (phone, code string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.phone, p.code
}

// One pairing request at a time per number: two at once could each open a window and leave two clients running.
var pairingLocks sync.Map

func lockPairing(instanceId string) func() {
	lock, _ := pairingLocks.LoadOrStore(instanceId, &sync.Mutex{})
	mu := lock.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

func (w whatsmeowService) pairingClient(instanceId string) *MyClient {
	ClientMapsMu.RLock()
	defer ClientMapsMu.RUnlock()
	return w.myClientPointer[instanceId]
}

// PairWithCode asks WhatsApp for the code that links `phone` to this instance, in a window with time to type it.
func (w whatsmeowService) PairWithCode(ctx context.Context, instanceId string, phone string) (*PairingCode, error) {
	defer lockPairing(instanceId)()

	mycli := w.pairingClient(instanceId)
	if mycli != nil && mycli.WAClient.Store.ID != nil {
		return nil, ErrAlreadyPaired
	}
	if mycli == nil || !mycli.WAClient.IsConnected() || mycli.pairing.left(time.Now()) < minPairingTime {
		var err error
		if mycli, err = w.openPairingWindow(ctx, instanceId, mycli); err != nil {
			return nil, err
		}
	}

	code, err := mycli.WAClient.PairPhone(ctx, phone, true, whatsmeow.PairClientChrome, pairingDisplay)
	if err != nil {
		return nil, fmt.Errorf("pairing failed: %w", err)
	}
	mycli.pairing.set(phone, code)
	return &PairingCode{Code: code, ExpiresIn: mycli.pairing.left(time.Now())}, nil
}

// openPairingWindow stops the client whose QR codes are running out, if any, and starts one with all of them ahead.
func (w whatsmeowService) openPairingWindow(ctx context.Context, instanceId string, old *MyClient) (*MyClient, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	if old != nil {
		old.renewing.Store(true)
		old.markQRTimedOut()
		ClientMapsMu.RLock()
		killChan := w.killChannel[instanceId]
		ClientMapsMu.RUnlock()
		SendKill(killChan, 5*time.Second)
		// StartClient leaves the maps by itself; starting before that would have it remove the new client.
		if err := waitFor(ctx, func() bool { return w.pairingClient(instanceId) != old }); err != nil {
			return nil, err
		}
	}

	if err := w.StartInstance(instanceId); err != nil {
		return nil, fmt.Errorf("failed to start instance: %w", err)
	}
	// whatsmeow only accepts PairPhone after the first QR event.
	var fresh *MyClient
	err := waitFor(ctx, func() bool {
		fresh = w.pairingClient(instanceId)
		return fresh != nil && fresh != old && fresh.pairing.left(time.Now()) > 0
	})
	return fresh, err
}

func waitFor(ctx context.Context, ready func() bool) error {
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			return errNoQRWindow
		case <-tick.C:
		}
	}
	return nil
}

// PendingPairingCode is the code on screen for an instance being linked by code: whether one was asked for, and the
// code, which changes when WhatsApp asks for a new one (refreshPairingCode) and is empty when it died.
func (w whatsmeowService) PendingPairingCode(instanceId string) (code string, asked bool) {
	mycli := w.pairingClient(instanceId)
	if mycli == nil || mycli.WAClient.Store.ID != nil {
		return "", false
	}
	phone, code := mycli.pairing.current()
	return code, phone != ""
}

// refreshPairingCode answers the phone's request for a new code: it makes one, or drops the old one when WhatsApp wants
// the person to ask for it. Runs outside the event dispatch, because PairPhone waits for an answer on the same socket.
func (mycli *MyClient) refreshPairingCode(manual bool) {
	phone, _ := mycli.pairing.current()
	if phone == "" {
		return
	}
	mycli.pairing.dropCode()
	log := mycli.loggerWrapper.GetLogger(mycli.userID)
	if manual {
		log.LogInfo("[%s] WhatsApp dropped the pairing code; a new one has to be asked for", mycli.userID)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	code, err := mycli.WAClient.PairPhone(ctx, phone, false, whatsmeow.PairClientChrome, pairingDisplay)
	if err != nil {
		log.LogError("[%s] Failed to refresh the pairing code: %v", mycli.userID, err)
		return
	}
	mycli.pairing.set(phone, code)
}
