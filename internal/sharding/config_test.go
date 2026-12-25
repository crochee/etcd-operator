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
		PartitionCount:    509,
		ReplicationFactor: 20,
		Load:              1.25,
	}
	if got != want {
		t.Errorf("the zero Config resolves to %+v, want %+v", got, want)
	}

	t.Setenv("POD_NAME", "another-pod")
	given := Config{PodName: "pod", LeaseNamespace: "elsewhere", LeasePrefix: "shard-",
		HeartbeatInterval: time.Second, LeaseDuration: 5 * time.Second,
		PartitionCount: 71, ReplicationFactor: 3, Load: 2}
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
		"a negative partition count":             func(c *Config) { c.PartitionCount = -1 },
		"a negative replication factor":          func(c *Config) { c.ReplicationFactor = -1 },
		"a load bound under one":                 func(c *Config) { c.Load = 0.9 },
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
