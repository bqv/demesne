package main

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/BurntSushi/toml"
)

type tomlDoc struct {
	Defaults map[string]any            `toml:"defaults"`
	Tenants  map[string]map[string]any `toml:"tenants"`
}

// parseTenantsTOML reads the same roster in TOML: one table per tenant, a [defaults] table merged
// into each, and `args` as an ARRAY of strings so one flag per element survives a space in a path.
func parseTenantsTOML(path string) ([]tenantSection, error) {
	var doc tomlDoc
	if _, err := toml.DecodeFile(path, &doc); err != nil {
		return nil, err
	}
	if len(doc.Tenants) == 0 {
		return nil, fmt.Errorf("%s: no [tenants.<name>] tables", path)
	}
	names := make([]string, 0, len(doc.Tenants))
	for name := range doc.Tenants {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]tenantSection, 0, len(names))
	for _, name := range names {
		merged := map[string]any{}
		for k, v := range doc.Defaults {
			merged[k] = v
		}
		for k, v := range doc.Tenants[name] {
			merged[k] = v
		}
		sec := tenantSection{name: name, kv: map[string]string{}}
		for key, val := range merged {
			if !tenantKeys[key] {
				return nil, fmt.Errorf("%s: unknown key %q", name, key)
			}
			switch key {
			case keyArgs:
				argv, err := tomlArgv(val)
				if err != nil {
					return nil, fmt.Errorf("%s: args: %w", name, err)
				}
				sec.argv = argv
			case keyModels, keyAliases, keyEnv:
				list, err := tomlList(val)
				if err != nil {
					return nil, fmt.Errorf("%s: %s: %w", name, key, err)
				}
				sec.kv[key] = strings.Join(list, " ")
			case keyVRAM, keyReadMBs:
				sec.kv[key] = tomlScalar(val)
			default:
				sec.kv[key] = tomlScalar(val)
			}
		}
		out = append(out, sec)
	}
	return out, nil
}

func tomlArgv(v any) ([]string, error) {
	switch t := v.(type) {
	case []any:
		out := make([]string, 0, len(t))
		for _, item := range t {
			out = append(out, tomlScalar(item))
		}
		return out, nil
	case string:
		return fields(t), nil
	}
	return nil, fmt.Errorf("expected an array of strings")
}

func tomlList(v any) ([]string, error) {
	switch t := v.(type) {
	case []any:
		out := make([]string, 0, len(t))
		for _, item := range t {
			out = append(out, tomlScalar(item))
		}
		return out, nil
	case string:
		return fields(t), nil
	}
	return nil, fmt.Errorf("expected an array of strings")
}

func tomlScalar(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case bool:
		return strconv.FormatBool(t)
	case int64:
		return strconv.FormatInt(t, 10)
	case float64:
		return strconv.FormatFloat(t, 'g', -1, 64)
	}
	return fmt.Sprint(v)
}

// writeTenantsTOML is the one-way converter the migration uses: the same sections, the same keys, but
// args as an array and numbers as numbers.
func writeTenantsTOML(path string, sections []tenantSection) error {
	doc := tomlDoc{Tenants: map[string]map[string]any{}}
	for _, sec := range sections {
		t := map[string]any{}
		for key, val := range sec.kv {
			switch key {
			case keyArgs:
				t[key] = sectionArgs(sec)
			case keyModels, keyAliases, keyEnv:
				t[key] = fields(val)
			case keyVRAM, keyReadMBs:
				if n, err := strconv.ParseInt(val, 10, 64); err == nil {
					t[key] = n
					continue
				}
				t[key] = val
			case keyEnabled:
				t[key] = !strings.EqualFold(val, "false") && val != ""
			default:
				t[key] = val
			}
		}
		doc.Tenants[sec.name] = t
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	fmt.Fprintf(f, "# demesne tenants -- one table per process, args as an array.\n")
	fmt.Fprintf(f, "# [defaults] is merged into every tenant that does not set the key itself.\n\n")
	return toml.NewEncoder(f).Encode(doc)
}
