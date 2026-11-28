package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestAReservationNeedsADeviceAndBytes(t *testing.T) {
	d := newTestDemesne(t, testConfig(t))
	for _, body := range []string{
		`{"bytes":1073741824}`,
		`{"bytes":1073741824,"device":"CPU"}`,
		`{"bytes":0,"device":"GT1030"}`,
		`{"bytes":`,
	} {
		rec := httptest.NewRecorder()
		d.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/reserve/hold", strings.NewReader(body)))
		if rec.Code == http.StatusOK {
			t.Fatalf("body %q was accepted as a held claim: %s", body, rec.Body.String())
		}
		if rec.Code != http.StatusBadRequest && rec.Code != http.StatusConflict {
			t.Fatalf("body %q answered %d: %s", body, rec.Code, rec.Body.String())
		}
	}
}

func TestAReservationIsReleasedOnlyByItsConnection(t *testing.T) {
	b := newReserveBoard()
	b.add(&reservation{ID: "rsv-aa", Device: "GT1030", Bytes: 1 << 30, Label: "bench"})
	b.add(&reservation{ID: "rsv-bb", Device: "GT1030", Bytes: 2 << 30, Label: "other"})
	if got := b.total("GT1030"); got != 3<<30 {
		t.Fatalf("total = %d", got)
	}
	time.Sleep(60 * time.Millisecond)
	if got := b.total("GT1030"); got != 3<<30 {
		t.Fatalf("a claim vanished without its connection closing: %d", got)
	}
	if !b.release("rsv-bb") || b.total("GT1030") != 1<<30 {
		t.Fatal("release did not free the reservation")
	}
	if b.release("rsv-bb") {
		t.Fatal("releasing twice reported success")
	}
}

func TestReservationsArePerCard(t *testing.T) {
	b := newReserveBoard()
	b.add(&reservation{ID: "rsv-x", Device: "RX7900", Bytes: 8 << 30, Label: "ppl"})
	if b.total("GT1030") != 0 {
		t.Fatal("a 7900 reservation counted against the 1030")
	}
	if b.total("RX7900") != 8<<30 {
		t.Fatal("the 7900 reservation was not counted")
	}
}

// A held reservation lives exactly as long as its connection: cancelling the request is the holder
// dying, and the claim must be gone with it (flock semantics, no TTL needed).
// A held claim is a flock on a lock file: while the holder keeps the descriptor open the claim lives,
// and the moment it closes -- process exit, crash, SIGKILL -- the watcher sees the lock free and drops
// the claim. That is what makes the holder's lifetime the reservation's lifetime.
func TestAHeldReservationDiesWithItsHoldersProcess(t *testing.T) {
	d := newTestDemesne(t, testConfig(t))
	srv := httptest.NewServer(d)
	defer srv.Close()

	resp, err := http.Post(srv.URL+"/reserve/hold", "application/json",
		strings.NewReader(`{"bytes":1048576,"label":"bench","device":"GT1030"}`))
	if err != nil {
		t.Skipf("hold refused in this fixture (no GT1030 to measure): %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Skipf("hold refused in this fixture: %d", resp.StatusCode)
	}
	var ack struct {
		ID   string `json:"id"`
		Lock string `json:"lock"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&ack); err != nil || ack.ID == "" || ack.Lock == "" {
		t.Fatalf("no lock in the acknowledgement: %+v (%v)", ack, err)
	}
	hold, err := os.OpenFile(ack.Lock, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(hold.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	if d.reserves.total("GT1030") == 0 {
		t.Fatal("the claim did not register")
	}
	if _, err := os.Stat(ack.Lock); err != nil {
		t.Fatalf("lock file missing: %v", err)
	}
	hold.Close()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		d.sweepReserveLocks()
		if d.reserves.total("GT1030") == 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("the claim outlived its lock")
}
