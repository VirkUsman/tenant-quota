package config

import (
	"testing"
	"time"
)

func TestParseAndFallback(t *testing.T) {
	c, err := Parse([]byte(`
default: {rate: 10, burst: 20}
tenants:
  acme: {rate: 100, burst: 200, max_concurrent: 5, lease_ttl: 2s}
`))
	if err != nil {
		t.Fatal(err)
	}
	if got := c.For("acme"); got.MaxConcurrent != 5 || got.LeaseTTL != 2*time.Second {
		t.Fatalf("acme: %+v", got)
	}
	if got := c.For("other"); got.Rate != 10 || got.LeaseTTL != DefaultLeaseTTL {
		t.Fatalf("default: %+v", got)
	}
}

func TestRejects(t *testing.T) {
	for _, y := range []string{
		`default: {rate: 5}`,
		`default: {rate: -1, burst: 1}`,
		`tenants: {a: {burst: 1, lease_ttl: 1ms}}`,
	} {
		if _, err := Parse([]byte(y)); err == nil {
			t.Errorf("expected error for %q", y)
		}
	}
}
