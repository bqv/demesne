package main

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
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
func TestAHeldReservationDiesWithItsConnection(t *testing.T) {
	d := newTestDemesne(t, testConfig(t))
	srv := httptest.NewServer(d)
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/reserve/hold",
		strings.NewReader(`{"bytes":1048576,"label":"bench","device":"GT1030"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Skipf("hold refused in this fixture (no GT1030 to measure): %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Skipf("hold refused in this fixture: %d", resp.StatusCode)
	}
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil || !strings.Contains(line, `"held":true`) {
		t.Fatalf("no hold acknowledgement: %q (%v)", line, err)
	}
	if got := d.reserves.total("GT1030"); got != 1<<20 {
		t.Fatalf("the hold did not register: %d", got)
	}
	cancel()
	resp.Body.Close()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if d.reserves.total("GT1030") == 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("the reservation outlived its connection")
}
