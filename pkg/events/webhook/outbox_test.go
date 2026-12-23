package webhook_producer

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// These run on a real PostgreSQL: OUTBOX_TEST_DB is the DSN of a throwaway one.
func testOutbox(t *testing.T) (Outbox, *gorm.DB) {
	t.Helper()
	dsn := os.Getenv("OUTBOX_TEST_DB")
	if dsn == "" {
		t.Skip("OUTBOX_TEST_DB not set")
	}
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&OutboxEntry{}); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("TRUNCATE webhook_outbox").Error; err != nil {
		t.Fatal(err)
	}
	return NewOutbox(db), db
}

func rows(t *testing.T, db *gorm.DB) (entries []OutboxEntry) {
	t.Helper()
	if err := db.Order("created_at").Find(&entries).Error; err != nil {
		t.Fatal(err)
	}
	return
}

type receiver struct {
	*httptest.Server
	up     atomic.Bool
	mu     sync.Mutex
	bodies []string
	calls  int
}

func newReceiver(t *testing.T, up bool) *receiver {
	r := &receiver{}
	r.up.Store(up)
	r.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		r.mu.Lock()
		defer r.mu.Unlock()
		r.calls++
		if !r.up.Load() {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		r.bodies = append(r.bodies, string(body))
	}))
	t.Cleanup(r.Close)
	return r
}

func (r *receiver) got() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.bodies...)
}

func TestMessageOutlivesAReceiverThatIsDown(t *testing.T) {
	outbox, db := testOutbox(t)
	p, srv := newProducer(""), newReceiver(t, false)
	p.UseOutbox(outbox)
	p.track(1)
	p.sendWebhookWithRetry(srv.URL, []byte("m1"), 2, time.Millisecond, "n1", true)
	if got := rows(t, db); len(got) != 1 || string(got[0].Body) != "m1" {
		t.Fatalf("not kept: %+v", got)
	}
	p.deliverDue(context.Background(), time.Now())
	if got := rows(t, db); len(got) != 1 || !got[0].NextAttempt.After(time.Now()) {
		t.Fatalf("a failed delivery must stay, for later: %+v", got)
	}
	srv.up.Store(true)
	p.deliverDue(context.Background(), time.Now().Add(time.Hour))
	if got := srv.got(); len(got) != 1 || got[0] != "m1" {
		t.Fatalf("delivered %v", got)
	}
	if got := rows(t, db); len(got) != 0 {
		t.Fatalf("a delivered message must not stay on disk: %+v", got)
	}
}

func TestMessageOutlivesTheProcess(t *testing.T) {
	outbox, db := testOutbox(t)
	srv := newReceiver(t, true)
	// The process died in its first round: the row is there, due only in ten minutes.
	if _, err := outbox.Save(srv.URL, []byte("m1"), "n1", time.Now().Add(outboxFirstRound)); err != nil {
		t.Fatal(err)
	}
	p := newProducer("")
	p.UseOutbox(outbox)
	p.deliverDue(context.Background(), time.Now())
	if len(srv.got()) != 0 {
		t.Fatal("a delivery still in its first round was sent twice")
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() { p.RunOutbox(ctx); close(stopped) }()
	for i := 0; i < 200 && (len(srv.got()) == 0 || len(rows(t, db)) > 0); i++ {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-stopped
	if got := srv.got(); len(got) != 1 || len(rows(t, db)) != 0 {
		t.Fatalf("delivered %v, left %d", got, len(rows(t, db)))
	}
}

func TestDeliveredMessageLeavesNothingOnDiskAndOtherEventsNeverTouchIt(t *testing.T) {
	outbox, db := testOutbox(t)
	p, up, down := newProducer(""), newReceiver(t, true), newReceiver(t, false)
	p.UseOutbox(outbox)
	_ = p.Produce("n1.message", []byte("m1"), up.URL, "n1")
	_ = p.Produce("n1.receipt", []byte("r1"), down.URL, "n1")
	p.Drain(5 * time.Second)
	if got := rows(t, db); len(got) != 0 {
		t.Fatalf("left on disk: %+v", got)
	}
	if got := up.got(); len(got) != 1 {
		t.Fatalf("delivered %v", got)
	}
}

func TestOneReceiverDownDoesNotHoldTheOthers(t *testing.T) {
	outbox, db := testOutbox(t)
	p, up, down := newProducer(""), newReceiver(t, true), newReceiver(t, false)
	p.UseOutbox(outbox)
	past := time.Now().Add(-time.Minute)
	for _, url := range []string{down.URL, down.URL, up.URL} {
		if _, err := outbox.Save(url, []byte("m"), "n1", past); err != nil {
			t.Fatal(err)
		}
	}
	p.deliverDue(context.Background(), time.Now())
	if len(up.got()) != 1 || down.calls != 1 || len(rows(t, db)) != 2 {
		t.Fatalf("up=%d down calls=%d left=%d", len(up.got()), down.calls, len(rows(t, db)))
	}
}

func TestGivesUpOnlyAfterTheKeepPeriod(t *testing.T) {
	outbox, db := testOutbox(t)
	p, srv := newProducer(""), newReceiver(t, false)
	p.UseOutbox(outbox)
	id, _ := outbox.Save(srv.URL, []byte("old"), "n1", time.Now())
	_, _ = outbox.Save(srv.URL, []byte("new"), "n1", time.Now())
	db.Model(&OutboxEntry{}).Where("id = ?", id).Update("created_at", time.Now().Add(-outboxKeep-time.Minute))
	p.deliverDue(context.Background(), time.Now())
	if got := rows(t, db); len(got) != 1 || string(got[0].Body) != "new" {
		t.Fatalf("left %+v", got)
	}
}

type brokenOutbox struct{ Outbox }

func (brokenOutbox) Save(string, []byte, string, time.Time) (string, error) {
	return "", io.ErrClosedPipe
}

func TestAMessageIsStillSentWhenTheDiskFails(t *testing.T) {
	p, srv := newProducer(""), newReceiver(t, true)
	p.UseOutbox(brokenOutbox{})
	_ = p.Produce("n1.message", []byte("m1"), srv.URL, "n1")
	p.Drain(5 * time.Second)
	if len(srv.got()) != 1 {
		t.Fatal("not delivered")
	}
}

func TestOutboxWaitGrowsToALimit(t *testing.T) {
	for attempts, want := range map[int]time.Duration{0: time.Minute, 1: 2 * time.Minute, 4: 16 * time.Minute, 5: outboxMaxWait, 6: outboxMaxWait, 500: outboxMaxWait} {
		if got := outboxWait(attempts); got != want {
			t.Errorf("%d: %v", attempts, got)
		}
	}
}
