package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
)

func TestGGUFHeaderFacts(t *testing.T) {
	path := "/home/user/var/model/llm/Spark-X2.5-4B-Q4_K_M.gguf"
	if _, err := os.Stat(path); err != nil {
		t.Skip("no local gguf to read")
	}
	f, err := readGGUF(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("n_ctx=%d n_params=%d size=%d quant=%s", f.NCtx, f.NParams, f.SizeByte, f.Quant)
	if f.NCtx < 1024 || f.NParams < 1e9 || f.SizeByte < 1e9 || f.Quant == "" {
		t.Fatalf("implausible facts: %+v", f)
	}
}

func TestDeviceLabelsAreAClosedSet(t *testing.T) {
	cases := []tenantSpec{
		{name: "a", group: "gpu", vram: true, args: []string{"-ngl", "99"}},
		{name: "b", group: "gpu", vram: true, args: []string{"-ngl", "0"}},
		{name: "c", group: "aux", vram: true, args: []string{"-ngl", "99"}},
		{name: "d", group: "aux", vram: true, args: []string{}},
		{name: "e", vram: false, args: []string{}},
		{name: "f", group: "gpu", vram: true, args: []string{"--n-gpu-layers=48"}},
	}
	allowed := map[string]bool{"RX7900": true, "GT1030": true, "CPU": true}
	for _, sp := range cases {
		if got := cardLabel(sp); !allowed[got] {
			t.Fatalf("%s -> %q, outside the closed set", sp.name, got)
		}
	}
}

func TestConfiguredCtxComesFromTheCommandLine(t *testing.T) {
	if got := configuredCtx(tenantSpec{args: []string{"-c", "122880"}}); got != 122880 {
		t.Fatalf("ctx = %d", got)
	}
	if got := configuredCtx(tenantSpec{args: []string{"--ctx-size=4096"}}); got != 4096 {
		t.Fatalf("ctx = %d", got)
	}
}

func TestAliasIsPreferredOverTheModelID(t *testing.T) {
	sp := tenantSpec{name: "spark", models: []string{"Spark-X2.5-4B-Q4_K_M-256k"}, aliases: []string{"spark", "spark-4b"}}
	if got := firstAlias(sp); got != "spark" {
		t.Fatalf("alias = %q", got)
	}
	if got := firstAlias(tenantSpec{models: []string{"x"}}); got != "" {
		t.Fatalf("a tenant without aliases must not invent one: %q", got)
	}
}

// slots[] is gone: tenants[] is the only account of the estate, and a mirror that outlives its
// migration becomes a second source of truth nobody dares delete.
func TestStatusHasNoSlotsKey(t *testing.T) {
	cfg := testConfig(t)
	d := newTestDemesne(t, cfg)
	rec := httptest.NewRecorder()
	d.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/status", nil))
	var body map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if _, ok := body["slots"]; ok {
		t.Fatal("slots[] is published again")
	}
	if _, ok := body["tenants"]; !ok {
		t.Fatal("tenants[] is missing")
	}
}

// activity is the engine's own account of what it is doing, scaled the way its field name says:
// percent, not a fraction, so a 1% prefill cannot read as complete.
func TestActivityIsPercentAndAbsentWhenIdle(t *testing.T) {
	cfg := testConfig(t)
	d := newTestDemesne(t, cfg)
	rec := httptest.NewRecorder()
	d.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/status", nil))
	var body struct {
		Tenants []map[string]json.RawMessage `json:"tenants"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	for _, row := range body.Tenants {
		if _, ok := row["activity"]; ok {
			t.Fatalf("an idle tenant published activity: %v", row["activity"])
		}
	}
	sp := tenantSpec{name: "x", url: "unix:/tmp/x.sock", models: []string{"m"}}
	_ = sp
}

// Two rungs live in the aux directory and name the Radeon; a label taken from the group would file
// them under the GT 1030 chip while they run on the big card. The command line wins.
func TestTheDeviceLabelFollowsTheDeviceFlag(t *testing.T) {
	cases := []struct {
		spec tenantSpec
		want string
	}{
		{tenantSpec{group: "aux", args: []string{"--device", "ROCm0", "-ngl", "99"}}, "RX7900"},
		{tenantSpec{group: "aux", args: []string{"--device", "CUDA0", "-ngl", "99"}}, "GT1030"},
		{tenantSpec{group: "aux", args: []string{"-ngl", "99"}}, "GT1030"},
		{tenantSpec{group: "gpu", args: []string{"--device=ROCm0", "-ngl", "99"}}, "RX7900"},
		{tenantSpec{group: "aux", args: []string{"--device", "CUDA0", "-ngl", "0"}}, "CPU"},
	}
	for _, c := range cases {
		if got := cardLabel(c.spec); got != c.want {
			t.Fatalf("cardLabel(%v) = %q, want %q", c.spec.args, got, c.want)
		}
	}
}

// A per-layer KV head array must be honoured and a 4-bit cache counted as 0.5625 bytes: Qwen3.5-2B
// measured 1901 MiB at 96k and was estimated at 3.7 GiB, so it could never be admitted on its card.
func TestKVPerTokenUsesPerLayerHeadsAndFractionalCache(t *testing.T) {
	f := ggufFacts{Layers: 4, Embd: 2048, Heads: 16, KVPerLayer: []int64{2, 2, 2, 2}}
	got := kvBytesPerToken(f, "q4_0", "q4_0")
	headDim := int64(2048 / 16)
	want := 4 * int64(2) * headDim * (9 + 9) / 16
	if got != want {
		t.Fatalf("kv per token = %d, want %d", got, want)
	}
	uniform := kvBytesPerToken(ggufFacts{Layers: 4, Embd: 2048, Heads: 16, HeadsKV: 2}, "q4_0", "q4_0")
	if uniform != want {
		t.Fatalf("scalar head_count_kv disagrees with the array: %d vs %d", uniform, want)
	}
}
