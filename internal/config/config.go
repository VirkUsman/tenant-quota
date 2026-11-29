// Package config loads per-tenant quota settings from YAML.
package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Tenant is the quota for one tenant.
type Tenant struct {
	// Rate is tokens added per second. Zero disables the rate check.
	Rate float64 `yaml:"rate"`
	// Burst is the bucket capacity. The bucket starts full.
	Burst int64 `yaml:"burst"`
	// MaxConcurrent caps live leases. Zero disables the concurrency check.
	MaxConcurrent int64 `yaml:"max_concurrent"`
	// LeaseTTL is how long a lease lives without a renewal.
	LeaseTTL time.Duration `yaml:"lease_ttl"`
}

// Config holds a default and per-tenant overrides.
type Config struct {
	Default Tenant            `yaml:"default"`
	Tenants map[string]Tenant `yaml:"tenants"`
}

// Defaults used when a field is left out.
const DefaultLeaseTTL = 30 * time.Second

// Parse reads YAML and validates it.
func Parse(b []byte) (*Config, error) {
	var c Config
	if err := yaml.Unmarshal(b, &c); err != nil {
		return nil, err
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

// Load reads and validates a file.
func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(b)
}

// For returns the settings for a tenant, falling back to the default.
func (c *Config) For(tenant string) Tenant {
	if t, ok := c.Tenants[tenant]; ok {
		return t
	}
	return c.Default
}

// Validate fills defaults and rejects nonsense.
func (c *Config) Validate() error {
	fix := func(name string, t *Tenant) error {
		if t.Rate < 0 || t.Burst < 0 || t.MaxConcurrent < 0 {
			return fmt.Errorf("%s: negative value", name)
		}
		if t.Rate > 0 && t.Burst == 0 {
			return fmt.Errorf("%s: rate set but burst is 0, nothing could ever be granted", name)
		}
		if t.Burst > 1<<31 {
			return fmt.Errorf("%s: burst too large", name)
		}
		if t.LeaseTTL == 0 {
			t.LeaseTTL = DefaultLeaseTTL
		}
		if t.LeaseTTL < 10*time.Millisecond {
			return fmt.Errorf("%s: lease_ttl below 10ms", name)
		}
		return nil
	}
	if err := fix("default", &c.Default); err != nil {
		return err
	}
	for k, t := range c.Tenants {
		if err := fix("tenant "+k, &t); err != nil {
			return err
		}
		c.Tenants[k] = t
	}
	return nil
}
