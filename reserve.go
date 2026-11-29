package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// reservation is an external process's claim on one card's VRAM. It exists because the estate is not
// the only thing that wants the GPU: a perplexity run and a load cannot both guess and both win.
type reservation struct {
	ID     string `json:"id"`
	Device string `json:"device"`
	Bytes  uint64 `json:"bytes"`
	Label  string `json:"label"`
	HeldMS int64  `json:"held_ms"`
	Lock   string `json:"lock,omitempty"`
}

type reserveBoard struct {
	mu sync.Mutex
	m  map[string]*reservation
}

func newReserveBoard() *reserveBoard { return &reserveBoard{m: map[string]*reservation{}} }

func (b *reserveBoard) total(device string) uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	var n uint64
	for _, r := range b.m {
		if r.Device == device {
			n += r.Bytes
		}
	}
	return n
}

func (b *reserveBoard) snapshot() []reservation {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]reservation, 0, len(b.m))
	for _, r := range b.m {
		out = append(out, *r)
	}
	return out
}

func (b *reserveBoard) add(r *reservation) { b.mu.Lock(); b.m[r.ID] = r; b.mu.Unlock() }

func (b *reserveBoard) release(id string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.m[id]; !ok {
		return false
	}
	delete(b.m, id)
	return true
}

// holder names the largest reservation on a device, for a refusal that says who is in the way.
func (b *reserveBoard) holder(device string) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var best *reservation
	for _, r := range b.m {
		if r.Device != device {
			continue
		}
		if best == nil || r.Bytes > best.Bytes {
			best = r
		}
	}
	if best == nil {
		return ""
	}
	return fmt.Sprintf("%.1f GiB by %s", float64(best.Bytes)/(1<<30), best.Label)
}

var reserveDevices = map[string]bool{"RX7900": true, "GT1030": true}

// freeVRAM is what is left on that card, measured rather than inferred: the AMD card through sysfs,
// the NVIDIA card through NVML's own tool because there is no sysfs equivalent.
func totalVRAM(device string) (uint64, error) {
	switch device {
	case "RX7900":
		if t := vramTotal(); t > 0 {
			return t, nil
		}
		return 0, errors.New("no amd card")
	case "GT1030":
		out, err := exec.Command("nvidia-smi", "--query-gpu=memory.total", "--format=csv,noheader,nounits").Output()
		if err != nil {
			return 0, err
		}
		mb, err := strconv.ParseUint(strings.TrimSpace(string(out)), 10, 64)
		if err != nil {
			return 0, err
		}
		return mb << 20, nil
	}
	return 0, fmt.Errorf("unknown device %q", device)
}

func freeVRAM(device string) (uint64, error) {
	switch device {
	case "RX7900":
		used, err := vramUsed()
		if err != nil {
			return 0, err
		}
		total := vramTotal()
		if total <= used {
			return 0, nil
		}
		return total - used, nil
	case "GT1030":
		out, err := exec.Command("nvidia-smi", "--query-gpu=memory.free", "--format=csv,noheader,nounits").Output()
		if err != nil {
			return 0, err
		}
		mb, err := strconv.ParseUint(strings.TrimSpace(string(out)), 10, 64)
		if err != nil {
			return 0, err
		}
		return mb << 20, nil
	}
	return 0, fmt.Errorf("unknown device %q", device)
}

func newReserveID() string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return "rsv-" + hex.EncodeToString(b)
}

type reserveRequest struct {
	Bytes  uint64 `json:"bytes"`
	Label  string `json:"label"`
	Device string `json:"device"`
}

func (d *demesne) createReservation(req reserveRequest) (*reservation, []string, error) {
	if !reserveDevices[req.Device] {
		return nil, nil, fmt.Errorf("device is required and must be RX7900 or GT1030 " +
			"(a reservation is a VRAM claim; the CPU has none, and host memory belongs to the cgroup fence)")
	}
	if req.Bytes == 0 {
		return nil, nil, errors.New("bytes is required")
	}
	if req.Label == "" {
		req.Label = "external"
	}
	free, err := freeVRAM(req.Device)
	if err != nil {
		return nil, nil, fmt.Errorf("cannot measure %s: %w", req.Device, err)
	}
	reclaimable, _ := d.reclaimableOn(req.Device)
	already := d.reserves.total(req.Device)
	if free+reclaimable < req.Bytes+already {
		return nil, nil, fmt.Errorf("%s has %s free and %s reclaimable from on-demand tenants, "+
			"but the reservation wants %s and %s is already reserved", req.Device,
			gib(free), gib(reclaimable), gib(req.Bytes), gib(already))
	}
	stopped := d.stopOnDemandOn(req.Device)
	res := &reservation{ID: newReserveID(), Device: req.Device, Bytes: req.Bytes, Label: req.Label,
		HeldMS: time.Now().UnixMilli()}
	res.Lock = reserveLockPath(res.ID)
	d.reserves.add(res)
	return res, stopped, nil
}

// handleReserveHold hands back a LOCK FILE the holder must flock and keep open: the kernel drops the
// lock when the holder's process dies, so the claim's lifetime is the holder's lifetime with nothing to
// time out and nothing to poll over TCP. An HTTP connection was tried first and failed the way only a
// network can: a killed client left a half-open socket, the heartbeat wrote into it happily, and the
// claim outlived the process that made it.
func (d *demesne) handleReserveHold(w http.ResponseWriter, r *http.Request) {
	req := reserveRequest{Device: r.URL.Query().Get("device"), Label: r.URL.Query().Get("label")}
	if r.Method == http.MethodPost {
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil && err != io.EOF {
			http.Error(w, "demesne: "+err.Error(), http.StatusBadRequest)
			return
		}
	}
	if n, err := strconv.ParseUint(r.URL.Query().Get("bytes"), 10, 64); err == nil && n > 0 {
		req.Bytes = n
	}
	res, stopped, err := d.createReservation(req)
	if err != nil {
		http.Error(w, "demesne: "+err.Error(), http.StatusConflict)
		return
	}
	if err := os.MkdirAll(reserveLockDir(), 0o700); err != nil {
		d.reserves.release(res.ID)
		http.Error(w, "demesne: lock dir: "+err.Error(), http.StatusInternalServerError)
		return
	}
	if f, err := os.OpenFile(res.Lock, os.O_CREATE|os.O_RDWR, 0o600); err == nil {
		f.Close()
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"id": res.ID, "device": res.Device, "bytes": res.Bytes, "label": res.Label,
		"stopped": stopped, "lock": res.Lock,
		"how": "open the lock path and flock(LOCK_EX) it, then keep the descriptor open: " +
			"the kernel releases it when your process dies",
	})
}

func reserveLockDir() string {
	if dir := os.Getenv("DEMESNE_RESERVE_DIR"); dir != "" {
		return dir
	}
	return filepath.Join(os.TempDir(), "demesne-reserve")
}

func reserveLockPath(id string) string { return filepath.Join(reserveLockDir(), id+".lock") }

// watchReserveLocks is the flock half: a claim whose lock file nobody holds is a dead holder. Taking
// the lock non-blockingly and getting it means its owner is gone, so the claim goes too. A file that
// has not appeared yet gets a grace period, because a holder may take a moment to open it.
func (d *demesne) watchReserveLocks() {
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-d.done:
			return
		case <-t.C:
			d.sweepReserveLocks()
		}
	}
}

func (d *demesne) sweepReserveLocks() {
	live := map[string]bool{}
	for _, res := range d.reserves.snapshot() {
		if res.Lock != "" {
			live[res.Lock] = true
		}
	}
	// A lock file with no claim behind it is litter from a previous daemon (a restart clears the board
	// but not the files). It cannot be a live claim: every claim is in the board before its file exists,
	// and the holder was cleared with the board.
	if entries, err := os.ReadDir(reserveLockDir()); err == nil {
		for _, e := range entries {
			path := filepath.Join(reserveLockDir(), e.Name())
			if live[path] || !strings.HasSuffix(e.Name(), ".lock") {
				continue
			}
			f, err := os.OpenFile(path, os.O_RDWR, 0o600)
			if err != nil {
				continue
			}
			if syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) == nil {
				_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
				f.Close()
				_ = os.Remove(path)
				continue
			}
			f.Close()
		}
	}
	for _, res := range d.reserves.snapshot() {
		if res.Lock == "" {
			continue
		}
		f, err := os.OpenFile(res.Lock, os.O_RDWR, 0o600)
		if err != nil {
			if time.Since(time.UnixMilli(res.HeldMS)) > 30*time.Second {
				d.reserves.release(res.ID)
			}
			continue
		}
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
			f.Close()
			d.reserves.release(res.ID)
			_ = os.Remove(res.Lock)
			log.Printf("reservation %s (%s, %s) released: its holder is gone", res.ID, res.Label, res.Device)
			continue
		}
		f.Close()
	}
}

func (d *demesne) handleReserveRelease(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete && r.Method != http.MethodPost {
		http.Error(w, "demesne: DELETE required", http.StatusMethodNotAllowed)
		return
	}
	id := strings.TrimPrefix(r.URL.Path, "/reserve/")
	if id == "" {
		http.Error(w, "demesne: no reservation id", http.StatusBadRequest)
		return
	}
	ok := d.reserves.release(id)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"released": ok, "id": id})
}

// reclaimableOn reports how much VRAM on that card is held by tenants a reservation may stop.
func (d *demesne) reclaimableOn(device string) (uint64, []*tenant) {
	var bytes uint64
	var out []*tenant
	for _, t := range d.tenantSnapshot() {
		up, _ := t.isUp()
		if !up || t.specOf().policy != policyOnDemand {
			continue
		}
		if deviceOf(t.specOf()) != device {
			continue
		}
		out = append(out, t)
		bytes += uint64(t.specOf().vramMB) << 20
	}
	return bytes, out
}

func (d *demesne) reclaimableBytes(ts []*tenant) uint64 {
	var n uint64
	for _, t := range ts {
		n += uint64(t.specOf().vramMB) << 20
	}
	return n
}

// stopOnDemandOn stops the on-demand tenants on a card and reports which ones, because a reservation
// that quietly took somebody's model away would be indistinguishable from a crash.
func (d *demesne) stopOnDemandOn(device string) []string {
	var stopped []string
	for _, t := range d.tenantSnapshot() {
		up, _ := t.isUp()
		if !up || t.specOf().policy != policyOnDemand {
			continue
		}
		if deviceOf(t.specOf()) != device {
			continue
		}
		d.drainPeer(t)
		d.evict(t, stopOperator, "a reservation on "+device+" wants the card")
		stopped = append(stopped, t.specOf().name)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		busy := false
		for _, t := range d.tenantSnapshot() {
			if up, _ := t.isUp(); up && deviceOf(t.specOf()) == device {
				busy = true
				break
			}
		}
		if !busy {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	return stopped
}

func deviceOf(spec tenantSpec) string { return cardLabel(spec) }

// reserveCommand is the client verb: hold a claim for the duration of a foreign command.
func reserveCommand(args []string, cfg config) {
	fs := flag.NewFlagSet("reserve", flag.ExitOnError)
	bytes := fs.String("bytes", "", "how much VRAM to hold, e.g. 1.7G or 1825361111")
	device := fs.String("device", "", "RX7900 or GT1030")
	label := fs.String("label", "", "who is holding it (default: the command's name)")
	flags, cmd, cmdArgs := splitAtDashDash(args)
	if err := fs.Parse(flags); err != nil {
		os.Exit(2)
	}
	n, err := parseBytes(*bytes)
	if err != nil {
		fmt.Fprintf(os.Stderr, "demesne: --bytes: %v\n", err)
		os.Exit(2)
	}
	if *label == "" {
		if cmd != "" {
			*label = filepath.Base(cmd)
		} else {
			*label = "external"
		}
	}
	body, _ := json.Marshal(map[string]any{"bytes": n, "label": *label, "device": *device})
	resp, errs := callBody(cfg, http.MethodPost, "/reserve/hold", body)
	if resp == "" {
		fmt.Fprintf(os.Stderr, "demesne: reserve: %s\n", strings.Join(errs, "; "))
		os.Exit(1)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "demesne: reserve: %v\n", err)
		os.Exit(1)
	}
	var got struct {
		ID      string   `json:"id"`
		Stopped []string `json:"stopped"`
		Lock    string   `json:"lock"`
	}
	if err := json.Unmarshal([]byte(resp), &got); err != nil || got.ID == "" {
		fmt.Fprintf(os.Stderr, "demesne: reserve: %s\n", strings.TrimSpace(resp))
		os.Exit(1)
	}
	hold, err := os.OpenFile(got.Lock, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		fmt.Fprintf(os.Stderr, "demesne: could not open the lock %s: %v\n", got.Lock, err)
		os.Exit(1)
	}
	if err := syscall.Flock(int(hold.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		fmt.Fprintf(os.Stderr, "demesne: could not take the lock %s: %v\n", got.Lock, err)
		os.Exit(1)
	}
	defer hold.Close()
	if len(got.Stopped) > 0 {
		fmt.Fprintf(os.Stderr, "demesne: holding %s as %s (stopped %s)\n", got.ID, *label, strings.Join(got.Stopped, ", "))
	} else {
		fmt.Fprintf(os.Stderr, "demesne: holding %s as %s\n", got.ID, *label)
	}
	release := func() {
		_ = os.Remove(got.Lock)
		_, _ = call(cfg, http.MethodDelete, "/reserve/"+got.ID)
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	done := make(chan int, 1)
	go func() {
		child := exec.Command(cmd, cmdArgs...)
		child.Stdin, child.Stdout, child.Stderr = os.Stdin, os.Stdout, os.Stderr
		child.Env = append(os.Environ(), "DEMESNE_RESERVATION="+got.ID)
		if err := child.Start(); err != nil {
			fmt.Fprintf(os.Stderr, "demesne: %v\n", err)
			done <- 127
			return
		}
		_ = child.Wait()
		done <- child.ProcessState.ExitCode()
	}()
	select {
	case code := <-done:
		release()
		os.Exit(code)
	case s := <-sig:
		_ = s
		release()
		os.Exit(143)
	}
}

// splitAtDashDash divides the verb's arguments into the flags before "--" and the command after it.
func splitAtDashDash(args []string) (flags []string, cmd string, cmdArgs []string) {
	for i, a := range args {
		if a != "--" {
			continue
		}
		flags = args[:i]
		if i+1 < len(args) {
			cmd = args[i+1]
			cmdArgs = args[i+2:]
		}
		return flags, cmd, cmdArgs
	}
	return args, "", nil
}

func parseBytes(s string) (uint64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, errors.New("empty")
	}
	mult := uint64(1)
	switch s[len(s)-1] {
	case 'k', 'K':
		mult, s = 1<<10, s[:len(s)-1]
	case 'm', 'M':
		mult, s = 1<<20, s[:len(s)-1]
	case 'g', 'G':
		mult, s = 1<<30, s[:len(s)-1]
	}
	n, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, err
	}
	return uint64(n * float64(mult)), nil
}
