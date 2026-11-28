package config

import (
	"strings"
	"testing"
	"time"
)

func TestParseDefaults(t *testing.T) {
	cfg, err := Parse([]byte("auth:\n  userlist: users.txt\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PoolMode != ModeTransaction || cfg.Pool.DefaultSize != 20 || cfg.Pool.QueryWaitTimeout.Duration != 30*time.Second {
		t.Fatalf("defaults not applied: %+v", cfg)
	}
}

func TestPoolFor(t *testing.T) {
	cfg, err := Parse([]byte(`
pool_mode: transaction
auth: {method: trust}
pool: {default_size: 10, min_size: 2, query_wait_timeout: 5s}
databases:
  big: {pool_size: 50, pool_mode: session}
  alias: {dbname: real}
`))
	if err != nil {
		t.Fatal(err)
	}
	if s := cfg.PoolFor("other"); s.MaxSize != 10 || s.Mode != ModeTransaction || s.ServerDB != "other" || s.QueryWaitTimeout != 5*time.Second {
		t.Fatalf("defaults: %+v", s)
	}
	if s := cfg.PoolFor("big"); s.MaxSize != 50 || s.Mode != ModeSession || s.MinSize != 2 {
		t.Fatalf("override: %+v", s)
	}
	if s := cfg.PoolFor("alias"); s.ServerDB != "real" {
		t.Fatalf("alias: %+v", s)
	}
}

func TestValidate(t *testing.T) {
	cases := map[string]string{
		"pool_mode: statement\nauth: {method: trust}":                 "pool_mode",
		"server: {sslmode: maybe}\nauth: {method: trust}":             "sslmode",
		"auth: {method: password}":                                    "auth.method",
		"auth: {method: md5}":                                         "userlist",
		"auth: {method: trust}\nclient_tls: {cert_file: a}":           "set together",
		"auth: {method: trust}\npool: {default_size: 0}":              "default_size",
		"auth: {method: trust}\ndatabases: {x: {pool_mode: y}}":       "databases.x",
		"auth: {method: trust}\npool: {query_wait_timeout: soon}":     "time",
		"auth: {method: trust}\nclient_tls: {required: true}":         "required",
		"auth: {method: trust}\npool: {default_size: 5, min_size: 6}": "min_size",
		"auth: {method: trust}\ndatabases: {x: {pool_size: -1}}":      "negative",
	}
	for data, want := range cases {
		_, err := Parse([]byte(data))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Parse(%q) err = %v, want it to mention %q", data, err, want)
		}
	}
}

func TestResolve(t *testing.T) {
	cfg := &Config{path: "/etc/pgmux/pgmux.yaml"}
	if got := cfg.Resolve("users.txt"); got != "/etc/pgmux/users.txt" {
		t.Fatalf("Resolve = %q", got)
	}
	if got := cfg.Resolve("/abs/users.txt"); got != "/abs/users.txt" {
		t.Fatalf("Resolve = %q", got)
	}
}

func TestRecoveryDefaults(t *testing.T) {
	cfg, err := Parse([]byte("auth:\n  userlist: users.txt\n"))
	if err != nil {
		t.Fatal(err)
	}
	s := cfg.PoolFor("db")
	if s.FailureThreshold != 3 || s.BackoffStart != time.Second || s.BackoffMax != 30*time.Second ||
		s.ProbeInterval != time.Second || s.RecoveryStep != 1 || s.RecoveryInterval != time.Second {
		t.Fatalf("unexpected recovery defaults: %+v", s)
	}
}

func TestRecoveryOverrides(t *testing.T) {
	cfg, err := Parse([]byte(`
auth: {method: trust}
pool:
  default_size: 10
  server_failure_threshold: 5
  server_backoff_start: 2s
  server_backoff_max: 1m
  server_probe_interval: 3s
  server_recovery_step: 4
  server_recovery_interval: 5s
databases:
  special:
    server_failure_threshold: 2
    server_backoff_start: 500ms
    server_recovery_step: 7
`))
	if err != nil {
		t.Fatal(err)
	}
	s := cfg.PoolFor("special")
	if s.FailureThreshold != 2 || s.BackoffStart != 500*time.Millisecond || s.RecoveryStep != 7 {
		t.Fatalf("database overrides not applied: %+v", s)
	}
	// Unspecified override fields inherit the pool defaults.
	if s.BackoffMax != time.Minute || s.ProbeInterval != 3*time.Second || s.RecoveryInterval != 5*time.Second {
		t.Fatalf("pool defaults not inherited: %+v", s)
	}
}

func TestRecoveryValidation(t *testing.T) {
	cases := map[string]string{
		"auth: {method: trust}\npool: {server_failure_threshold: -1}":                      "server_failure_threshold",
		"auth: {method: trust}\npool: {server_backoff_start: 0s}":                          "server_backoff_start",
		"auth: {method: trust}\npool: {server_backoff_start: 10s, server_backoff_max: 1s}": "server_backoff_max",
		"auth: {method: trust}\npool: {server_probe_interval: 0s}":                         "server_probe_interval",
		"auth: {method: trust}\npool: {server_recovery_step: 0}":                           "server_recovery_step",
		"auth: {method: trust}\npool: {server_recovery_interval: -1s}":                     "server_recovery_interval",
	}
	for data, want := range cases {
		_, err := Parse([]byte(data))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Parse(%q) err = %v, want it to mention %q", data, err, want)
		}
	}
	// Zero threshold disables the feature, so other zero-valued fields must not be rejected.
	if _, err := Parse([]byte("auth: {method: trust}\npool: {server_failure_threshold: 0}")); err != nil {
		t.Fatalf("disabling recovery should validate: %v", err)
	}
}
