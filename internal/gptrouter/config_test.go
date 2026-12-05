package gptrouter

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeConfig(t *testing.T, text string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(path, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadCodexConfigAuthSourcesAndDefaults(t *testing.T) {
	t.Setenv("ROUTER_TEST_CREDENTIAL", "fixture-credential")
	t.Setenv("ROUTER_TEST_ACTOR", "fixture-actor")
	for _, auth := range []string{
		`env_key = "ROUTER_TEST_CREDENTIAL"`,
		`auth = { env = "ROUTER_TEST_CREDENTIAL" }`,
		`auth = { env_key = "ROUTER_TEST_CREDENTIAL" }`,
		`auth = { command = "printf", args = ["fixture-credential\n"] }`,
		`auth = { token_file = "token" }`,
		`auth = { file = "token" }`,
		`http_headers = { Authorization = "Bearer fixture-credential" }`,
	} {
		t.Run(auth, func(t *testing.T) {
			path := writeConfig(t, `
model = "unrelated-model"
[model_providers.model_hub]
base_url = "http://primary.invalid/v1"
`+auth+`
[model_providers.ferry]
base_url = "http://fallback.invalid/v1/"
env_key = "ROUTER_TEST_CREDENTIAL"
[model_providers.ferry.http_headers]
x-custom = "configured-header"
[model_providers.ferry.env_http_headers]
x-actor = "ROUTER_TEST_ACTOR"
`)
			if err := os.WriteFile(filepath.Join(filepath.Dir(path), "token"), []byte("fixture-credential\n"), 0600); err != nil {
				t.Fatal(err)
			}
			config, err := LoadFromCodexConfig(path)
			if err != nil {
				t.Fatal(err)
			}
			if config.MaxInFlight != 5 || config.FirstByteTimeout != 25*time.Second || config.Cooldown != 120*time.Second ||
				config.StickyCooldown != 3*time.Minute ||
				config.RampCleanCount != 3 || config.Primary.Model != "gpt-6-astra" || config.Fallback.Model != "ferry-gpt-6-astra-ap" ||
				config.Primary.Headers.Get("Authorization") != "Bearer fixture-credential" ||
				config.Fallback.Headers.Get("X-Actor") != "fixture-actor" {
				t.Fatal("configuration mismatch")
			}
			encoded, err := json.Marshal(config)
			if err != nil || strings.Contains(string(encoded), "fixture") {
				t.Fatal("configuration leaks credentials")
			}
		})
	}
}

func TestMissingAndInvalidConfigDoesNotLeakSecrets(t *testing.T) {
	if _, err := LoadFromCodexConfig(filepath.Join(t.TempDir(), "absent")); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	if _, err := LoadFromCodexConfig(writeConfig(t, `[model_providers.ferry]`)); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	for _, config := range []string{
		`fixture-secret INVALID TOML`,
		`[model_providers.model_hub]
base_url = "http://primary.invalid/v1"
auth = { command = "sh", args = ["-c", "echo fixture-secret >&2; exit 1"] }
[model_providers.ferry]
base_url = "http://fallback.invalid/v1"
env_key = "NOT_DEFINED_ROUTER_TEST"
`,
	} {
		_, err := LoadFromCodexConfig(writeConfig(t, config))
		if err == nil || strings.Contains(err.Error(), "fixture-secret") {
			t.Fatal("unsafe configuration error")
		}
	}
}

func TestInvalidLimitsAndURLs(t *testing.T) {
	for _, config := range []Config{
		{MaxInFlight: -1}, {FirstByteTimeout: -1}, {Cooldown: -1}, {StickyCooldown: -1}, {RampCleanCount: -1},
		{Primary: Upstream{BaseURL: "file:///tmp/token"}},
		{Primary: Upstream{BaseURL: "http://credential@upstream.invalid/v1"}},
	} {
		if _, err := New(config); err == nil {
			t.Fatal("accepted invalid configuration")
		}
	}
}

func TestCodexRouterTuningAndEmptyCredentials(t *testing.T) {
	base := `
[model_providers.model_hub]
base_url = "http://primary.invalid/v1"
auth = { command = "printf", args = ["fixture"] }
[model_providers.ferry]
base_url = "http://fallback.invalid/v1"
http_headers = { Authorization = "Bearer fixture" }
`
	config, err := LoadFromCodexConfig(writeConfig(t, base+`
[a2a_gpt_router]
max_inflight = 2
first_byte_timeout = "3s"
cooldown = "1m"
sticky_cooldown = "80ms"
ramp_clean_count = 4
`))
	if err != nil || config.MaxInFlight != 2 || config.FirstByteTimeout != 3*time.Second ||
		config.Cooldown != time.Minute || config.StickyCooldown != 80*time.Millisecond || config.RampCleanCount != 4 {
		t.Fatal("router tuning not loaded", err)
	}
	for _, tuning := range []string{`first_byte_timeout = "broken"`, `cooldown = "-1s"`, `sticky_cooldown = "-1s"`, `sticky_cooldown = "broken"`, `max_inflight = -1`} {
		if _, err := LoadFromCodexConfig(writeConfig(t, base+"\n[a2a_gpt_router]\n"+tuning)); err == nil {
			t.Fatal("invalid router tuning accepted")
		}
	}
	empty := strings.Replace(base, `args = ["fixture"]`, `args = [""]`, 1)
	if _, err := LoadFromCodexConfig(writeConfig(t, empty)); err == nil {
		t.Fatal("empty credential accepted")
	}
}
