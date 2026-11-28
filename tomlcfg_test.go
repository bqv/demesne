package main

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestTOMLRoundTripsTheRoster(t *testing.T) {
	ini := filepath.Join(t.TempDir(), "tenants.ini")
	body := `[t1]
url = unix:/tmp/t1.sock
bin = /usr/bin/llama-server
args = --device CUDA0 -m /srv/model/aux/x.gguf -c 8192
models = x x-alias
policy = on-demand
start = demand
idle = 15m
vram_mb = 1900
memory_high = 2G
memory_max = 3G

[t2]
url = http://127.0.0.1:1
models = y
kind = model
policy = keep
`
	if err := os.WriteFile(ini, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	sections, err := parseTenantsFile(ini)
	if err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "tenants.toml")
	if err := writeTenantsTOML(out, sections); err != nil {
		t.Fatal(err)
	}
	back, err := parseTenantsFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if len(back) != len(sections) {
		t.Fatalf("round trip changed the tenant count: %d vs %d", len(back), len(sections))
	}
	for i := range sections {
		if sections[i].name != back[i].name {
			t.Fatalf("name order changed: %s vs %s", sections[i].name, back[i].name)
		}
		if !reflect.DeepEqual(sectionArgs(sections[i]), sectionArgs(back[i])) {
			t.Fatalf("%s: argv changed\n  in  %v\n  out %v", sections[i].name, sectionArgs(sections[i]), sectionArgs(back[i]))
		}
		if sections[i].kv[keyPolicy] != back[i].kv[keyPolicy] {
			t.Fatalf("%s: policy changed", sections[i].name)
		}
		if sections[i].kv[keyModels] != back[i].kv[keyModels] {
			t.Fatalf("%s: models changed: %q vs %q", sections[i].name, sections[i].kv[keyModels], back[i].kv[keyModels])
		}
	}
}
