// Package config loads and watches the pgmux YAML configuration.
package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"gopkg.in/yaml.v3"
)

// Pool modes.
const (
	ModeSession     = "session"
	ModeTransaction = "transaction"
)

// Duration is a time.Duration that YAML reads from strings such as "30s".
type Duration struct{ time.Duration }

// UnmarshalYAML parses a Go duration string.
func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	v, err := time.ParseDuration(n.Value)
	if err != nil {
		return fmt.Errorf("line %d: %w", n.Line, err)
	}
	d.Duration = v
	return nil
}

// MarshalYAML writes the duration as a string.
func (d Duration) MarshalYAML() (any, error) { return d.String(), nil }

// Config is the complete pgmux configuration.
type Config struct {
	Listen          string              `yaml:"listen"`
	AdminListen     string              `yaml:"admin_listen"`
	AdminReadOnly   bool                `yaml:"admin_read_only"`
	DashboardDir    string              `yaml:"dashboard_dir"`
	PoolMode        string              `yaml:"pool_mode"`
	ShutdownTimeout Duration            `yaml:"shutdown_timeout"`
	MaxClientConn   int                 `yaml:"max_client_conn"`
	Server          Server              `yaml:"server"`
	ClientTLS       ClientTLS           `yaml:"client_tls"`
	Auth            Auth                `yaml:"auth"`
	Pool            Pool                `yaml:"pool"`
	Databases       map[string]Database `yaml:"databases"`
	Users           map[string]User     `yaml:"users"`

	// path is the file the config came from. Relative paths in the config resolve against its folder.
	path string
}

// Server describes the Postgres server behind the pooler.
type Server struct {
	Host           string   `yaml:"host"`
	Port           int      `yaml:"port"`
	SSLMode        string   `yaml:"sslmode"`
	SSLRootCert    string   `yaml:"sslrootcert"`
	ConnectTimeout Duration `yaml:"connect_timeout"`
}

// ClientTLS configures TLS for client connections.
type ClientTLS struct {
	CertFile string `yaml:"cert_file"`
	KeyFile  string `yaml:"key_file"`
	Required bool   `yaml:"required"`
}

// Enabled reports if the pooler accepts TLS from clients.
func (t ClientTLS) Enabled() bool { return t.CertFile != "" && t.KeyFile != "" }

// Auth configures client authentication.
type Auth struct {
	Method     string `yaml:"method"`
	Userlist   string `yaml:"userlist"`
	AuthUser   string `yaml:"auth_user"`
	AuthQuery  string `yaml:"auth_query"`
	AuthDBName string `yaml:"auth_dbname"`
}

// Pool holds the default pool settings.
type Pool struct {
	DefaultSize       int      `yaml:"default_size"`
	MinSize           int      `yaml:"min_size"`
	IdleTimeout       Duration `yaml:"idle_timeout"`
	MaxLifetime       Duration `yaml:"max_lifetime"`
	QueryWaitTimeout  Duration `yaml:"query_wait_timeout"`
	HealthCheckPeriod Duration `yaml:"health_check_period"`
	ResetQuery        string   `yaml:"reset_query"`
	// ServerLifetime settings govern the per-backend connection recovery window.
	ServerFailureThreshold int      `yaml:"server_failure_threshold"`
	ServerBackoffStart     Duration `yaml:"server_backoff_start"`
	ServerBackoffMax       Duration `yaml:"server_backoff_max"`
	ServerProbeInterval    Duration `yaml:"server_probe_interval"`
	ServerRecoveryStep     int      `yaml:"server_recovery_step"`
	ServerRecoveryInterval Duration `yaml:"server_recovery_interval"`
}

// Database overrides pool settings for one database name.
type Database struct {
	DBName   string `yaml:"dbname"`
	PoolSize int    `yaml:"pool_size"`
	MinSize  int    `yaml:"min_size"`
	PoolMode string `yaml:"pool_mode"`
	// Recovery window overrides. Zero values fall back to the pool defaults.
	ServerFailureThreshold int      `yaml:"server_failure_threshold"`
	ServerBackoffStart     Duration `yaml:"server_backoff_start"`
	ServerBackoffMax       Duration `yaml:"server_backoff_max"`
	ServerProbeInterval    Duration `yaml:"server_probe_interval"`
	ServerRecoveryStep     int      `yaml:"server_recovery_step"`
	ServerRecoveryInterval Duration `yaml:"server_recovery_interval"`
}

// User holds per-user limits.
type User struct {
	MaxConnections int `yaml:"max_connections"`
}

// Default returns a config with all defaults set.
func Default() *Config {
	return &Config{
		Listen:          "0.0.0.0:6432",
		AdminListen:     "127.0.0.1:9930",
		PoolMode:        ModeTransaction,
		ShutdownTimeout: Duration{30 * time.Second},
		MaxClientConn:   10000,
		Server: Server{
			Host:           "127.0.0.1",
			Port:           5432,
			SSLMode:        "disable",
			ConnectTimeout: Duration{5 * time.Second},
		},
		Auth: Auth{
			Method:     "scram-sha-256",
			AuthQuery:  "SELECT usename, passwd FROM pg_shadow WHERE usename = $1",
			AuthDBName: "postgres",
		},
		Pool: Pool{
			DefaultSize:            20,
			IdleTimeout:            Duration{10 * time.Minute},
			MaxLifetime:            Duration{time.Hour},
			QueryWaitTimeout:       Duration{30 * time.Second},
			HealthCheckPeriod:      Duration{30 * time.Second},
			ResetQuery:             "DISCARD ALL",
			ServerFailureThreshold: 3,
			ServerBackoffStart:     Duration{time.Second},
			ServerBackoffMax:       Duration{30 * time.Second},
			ServerProbeInterval:    Duration{time.Second},
			ServerRecoveryStep:     1,
			ServerRecoveryInterval: Duration{time.Second},
		},
	}
}

// Load reads and validates the config file at path.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	cfg, err := Parse(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	cfg.path = path
	return cfg, nil
}

// Parse reads and validates config data.
func Parse(data []byte) (*Config, error) {
	cfg := Default()
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// Validate checks the config for invalid values.
func (c *Config) Validate() error {
	var errs []error
	if !validMode(c.PoolMode) {
		errs = append(errs, fmt.Errorf("pool_mode must be %q or %q", ModeSession, ModeTransaction))
	}
	switch c.Server.SSLMode {
	case "disable", "prefer", "require", "verify-ca", "verify-full":
	default:
		errs = append(errs, fmt.Errorf("server.sslmode %q is not valid", c.Server.SSLMode))
	}
	switch c.Auth.Method {
	case "trust", "md5", "scram-sha-256":
	default:
		errs = append(errs, fmt.Errorf("auth.method %q is not valid", c.Auth.Method))
	}
	if c.Auth.Method != "trust" && c.Auth.Userlist == "" && c.Auth.AuthUser == "" {
		errs = append(errs, errors.New("auth.userlist or auth.auth_user is required unless auth.method is trust"))
	}
	if (c.ClientTLS.CertFile == "") != (c.ClientTLS.KeyFile == "") {
		errs = append(errs, errors.New("client_tls.cert_file and client_tls.key_file must be set together"))
	}
	if c.ClientTLS.Required && !c.ClientTLS.Enabled() {
		errs = append(errs, errors.New("client_tls.required needs cert_file and key_file"))
	}
	if c.Pool.DefaultSize <= 0 {
		errs = append(errs, errors.New("pool.default_size must be greater than 0"))
	}
	if c.Pool.MinSize < 0 || c.Pool.MinSize > c.Pool.DefaultSize {
		errs = append(errs, errors.New("pool.min_size must be between 0 and pool.default_size"))
	}
	if c.Pool.ServerFailureThreshold < 0 {
		errs = append(errs, errors.New("pool.server_failure_threshold must not be negative"))
	} else if err := validateRecovery("pool", c.Pool.ServerFailureThreshold, c.Pool.ServerBackoffStart.Duration,
		c.Pool.ServerBackoffMax.Duration, c.Pool.ServerProbeInterval.Duration,
		c.Pool.ServerRecoveryStep, c.Pool.ServerRecoveryInterval.Duration); err != nil {
		errs = append(errs, err)
	}
	for name, db := range c.Databases {
		if db.PoolMode != "" && !validMode(db.PoolMode) {
			errs = append(errs, fmt.Errorf("databases.%s.pool_mode %q is not valid", name, db.PoolMode))
		}
		if db.PoolSize < 0 || db.MinSize < 0 {
			errs = append(errs, fmt.Errorf("databases.%s: sizes must not be negative", name))
		}
		if db.ServerFailureThreshold < 0 {
			errs = append(errs, fmt.Errorf("databases.%s.server_failure_threshold must not be negative", name))
			continue
		}
		// Override fields that stay zero inherit the pool defaults; validate the merged result.
		threshold := orDefault(db.ServerFailureThreshold, c.Pool.ServerFailureThreshold)
		if threshold == 0 {
			continue // feature disabled
		}
		if err := validateRecovery("databases."+name, threshold,
			orDefaultDur(db.ServerBackoffStart.Duration, c.Pool.ServerBackoffStart.Duration),
			orDefaultDur(db.ServerBackoffMax.Duration, c.Pool.ServerBackoffMax.Duration),
			orDefaultDur(db.ServerProbeInterval.Duration, c.Pool.ServerProbeInterval.Duration),
			orDefault(db.ServerRecoveryStep, c.Pool.ServerRecoveryStep),
			orDefaultDur(db.ServerRecoveryInterval.Duration, c.Pool.ServerRecoveryInterval.Duration)); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func orDefault(v, def int) int {
	if v != 0 {
		return v
	}
	return def
}

func orDefaultDur(v, def time.Duration) time.Duration {
	if v != 0 {
		return v
	}
	return def
}

// validateRecovery checks the recovery window settings. A zero failure threshold disables
// the feature; then the remaining fields are not constrained.
func validateRecovery(prefix string, threshold int, backoffStart, backoffMax, probeInterval time.Duration, recoveryStep int, recoveryInterval time.Duration) error {
	if threshold == 0 {
		return nil
	}
	switch {
	case backoffStart <= 0:
		return fmt.Errorf("%s.server_backoff_start must be greater than 0", prefix)
	case backoffMax < backoffStart:
		return fmt.Errorf("%s.server_backoff_max must be at least server_backoff_start", prefix)
	case probeInterval <= 0:
		return fmt.Errorf("%s.server_probe_interval must be greater than 0", prefix)
	case recoveryStep < 1:
		return fmt.Errorf("%s.server_recovery_step must be greater than 0", prefix)
	case recoveryInterval <= 0:
		return fmt.Errorf("%s.server_recovery_interval must be greater than 0", prefix)
	}
	return nil
}

func validMode(m string) bool { return m == ModeSession || m == ModeTransaction }

// Resolve returns p relative to the config file folder, unless p is absolute.
func (c *Config) Resolve(p string) string {
	if p == "" || filepath.IsAbs(p) || c.path == "" {
		return p
	}
	return filepath.Join(filepath.Dir(c.path), p)
}

// Path returns the file the config came from.
func (c *Config) Path() string { return c.path }

// PoolSettings is the effective pool configuration for one database.
type PoolSettings struct {
	ServerDB         string
	Mode             string
	MaxSize          int
	MinSize          int
	IdleTimeout      time.Duration
	MaxLifetime      time.Duration
	QueryWaitTimeout time.Duration
	HealthCheck      time.Duration
	ResetQuery       string

	// Recovery window for a backend that fails several connection attempts in a row.
	// FailureThreshold 0 disables the window.
	FailureThreshold int
	BackoffStart     time.Duration
	BackoffMax       time.Duration
	ProbeInterval    time.Duration
	RecoveryStep     int
	RecoveryInterval time.Duration
}

// PoolFor merges the defaults with the overrides for database db.
func (c *Config) PoolFor(db string) PoolSettings {
	s := PoolSettings{
		ServerDB:         db,
		Mode:             c.PoolMode,
		MaxSize:          c.Pool.DefaultSize,
		MinSize:          c.Pool.MinSize,
		IdleTimeout:      c.Pool.IdleTimeout.Duration,
		MaxLifetime:      c.Pool.MaxLifetime.Duration,
		QueryWaitTimeout: c.Pool.QueryWaitTimeout.Duration,
		HealthCheck:      c.Pool.HealthCheckPeriod.Duration,
		ResetQuery:       c.Pool.ResetQuery,
		FailureThreshold: c.Pool.ServerFailureThreshold,
		BackoffStart:     c.Pool.ServerBackoffStart.Duration,
		BackoffMax:       c.Pool.ServerBackoffMax.Duration,
		ProbeInterval:    c.Pool.ServerProbeInterval.Duration,
		RecoveryStep:     c.Pool.ServerRecoveryStep,
		RecoveryInterval: c.Pool.ServerRecoveryInterval.Duration,
	}
	if o, ok := c.Databases[db]; ok {
		if o.DBName != "" {
			s.ServerDB = o.DBName
		}
		if o.PoolSize > 0 {
			s.MaxSize = o.PoolSize
		}
		if o.MinSize > 0 {
			s.MinSize = min(o.MinSize, s.MaxSize)
		}
		if o.PoolMode != "" {
			s.Mode = o.PoolMode
		}
		if o.ServerFailureThreshold != 0 {
			s.FailureThreshold = o.ServerFailureThreshold
		}
		if o.ServerBackoffStart.Duration > 0 {
			s.BackoffStart = o.ServerBackoffStart.Duration
		}
		if o.ServerBackoffMax.Duration > 0 {
			s.BackoffMax = o.ServerBackoffMax.Duration
		}
		if o.ServerProbeInterval.Duration > 0 {
			s.ProbeInterval = o.ServerProbeInterval.Duration
		}
		if o.ServerRecoveryStep > 0 {
			s.RecoveryStep = o.ServerRecoveryStep
		}
		if o.ServerRecoveryInterval.Duration > 0 {
			s.RecoveryInterval = o.ServerRecoveryInterval.Duration
		}
	}
	return s
}
