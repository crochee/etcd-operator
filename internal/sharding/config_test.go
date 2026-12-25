package sharding

import (
	"testing"
	"time"
)

func TestAZeroConfigTakesTheDefaultsAndThePodIdentityFromTheEnvironment(t *testing.T) {
	t.Setenv("POD_NAME", "etcd-operator-7d9f6c")
	t.Setenv("POD_NAMESPACE", "operators")
	got, err := Config{}.resolve()
	if err != nil {
		t.Fatalf("resolving the zero Config: %v", err)
	}
	want := Config{
		PodName:           "etcd-operator-7d9f6c",
		LeaseNamespace:    "operators",
		LeasePrefix:       "etcd-operator-shard-",
		HeartbeatInterval: 10 * time.Second,
		LeaseDuration:     30 * time.Second,
	}
	if got != want {
		t.Errorf("the zero Config resolves to %+v, want %+v", got, want)
	}

	t.Setenv("POD_NAME", "another-pod")
	given := Config{PodName: "pod", LeaseNamespace: "elsewhere", LeasePrefix: "shard-",
		HeartbeatInterval: time.Second, LeaseDuration: 5 * time.Second}
	if got, err = given.resolve(); err != nil || got != given {
		t.Errorf("a full Config resolves to %+v, %v; want itself", got, err)
	}
}

func TestAConfigNoReplicaCouldRunWithIsRefused(t *testing.T) {
	sound := func() Config {
		return Config{PodName: "etcd-operator-7d9f6c", LeaseNamespace: "operators"}
	}
	breaks := map[string]func(*Config){
		"no pod name":                            func(c *Config) { c.PodName = "" },
		"no lease namespace":                     func(c *Config) { c.LeaseNamespace = "" },
		"a lease name that is not a DNS name":    func(c *Config) { c.LeasePrefix = "Shard_" },
		"a negative heartbeat":                   func(c *Config) { c.HeartbeatInterval = -time.Second },
		"a heartbeat the lease does not outlast": func(c *Config) { c.HeartbeatInterval = 30 * time.Second },
		"a negative lease duration":              func(c *Config) { c.LeaseDuration = -time.Second },
	}
	for name, breakIt := range breaks {
		t.Run(name, func(t *testing.T) {
			cfg := sound()
			breakIt(&cfg)
			if _, err := cfg.resolve(); err == nil {
				t.Errorf("Config %+v was accepted", cfg)
			}
		})
	}
	if _, err := sound().resolve(); err != nil {
		t.Fatalf("the sound Config was refused: %v", err)
	}
}
