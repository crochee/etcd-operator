package sharding

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

// What a zero field of Config takes.
const (
	defaultHeartbeatInterval = 10 * time.Second
	defaultLeaseDuration     = 30 * time.Second
	defaultLeasePrefix       = "etcd-operator-shard-"

	defaultPartitionCount    = 509
	defaultReplicationFactor = 20
	defaultLoad              = 1.25

	// podNameEnv and podNamespaceEnv are how the Deployment tells a replica
	// who it is and where it runs.
	podNameEnv      = "POD_NAME"
	podNamespaceEnv = "POD_NAMESPACE"
)

// Config is how a replica takes part in sharding. A zero field takes its
// default. The ring parameters have to be the same on every replica, so they
// are changed only with every replica stopped first.
type Config struct {
	// PodName names this replica: its Lease is called the lease prefix and
	// it, and the ring knows the replica by it.
	PodName string

	// LeaseNamespace is where the replicas keep their Leases: the operator's
	// own namespace, whatever the namespaces of its clusters are.
	LeaseNamespace string

	// LeasePrefix tells the Leases of this Deployment from the other Leases
	// of the namespace.
	LeasePrefix string

	// HeartbeatInterval is how often a replica renews its Lease.
	HeartbeatInterval time.Duration

	// LeaseDuration is how long a Lease counts after its renewal.
	LeaseDuration time.Duration

	// PartitionCount is the number of partitions the shard keys are spread
	// over, ReplicationFactor how many times each replica sits on the ring,
	// and Load the share of the partitions a replica may hold at most, as a
	// multiple of the average.
	PartitionCount    int
	ReplicationFactor int
	Load              float64
}

// resolve returns c ready to run: every zero field takes its default, the pod
// name and the lease namespace come from the environment when left out, and a
// Config no replica could join the ring with is refused.
func (c Config) resolve() (Config, error) {
	if c.PodName == "" {
		c.PodName = os.Getenv(podNameEnv)
	}
	if c.LeaseNamespace == "" {
		c.LeaseNamespace = os.Getenv(podNamespaceEnv)
	}
	switch {
	case c.PodName == "":
		return Config{}, errors.New("no pod name: Config.PodName or POD_NAME")
	case c.LeaseNamespace == "":
		return Config{}, errors.New("no lease namespace: Config.LeaseNamespace or POD_NAMESPACE")
	}
	if c.LeasePrefix == "" {
		c.LeasePrefix = defaultLeasePrefix
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = defaultHeartbeatInterval
	}
	if c.LeaseDuration == 0 {
		c.LeaseDuration = defaultLeaseDuration
	}
	c = c.withRingDefaults()
	// The ring panics when it finds no room for its partitions, which a load
	// bound under one or a negative count brings about.
	switch {
	case c.HeartbeatInterval < 0:
		return Config{}, fmt.Errorf("the heartbeat interval %s is negative", c.HeartbeatInterval)
	case c.LeaseDuration < 0:
		return Config{}, fmt.Errorf("the lease duration %s is negative", c.LeaseDuration)
	case c.HeartbeatInterval >= c.LeaseDuration:
		return Config{}, fmt.Errorf("the lease duration %s does not outlast the heartbeat interval %s",
			c.LeaseDuration, c.HeartbeatInterval)
	case c.PartitionCount < 0:
		return Config{}, fmt.Errorf("the partition count %d is negative", c.PartitionCount)
	case c.ReplicationFactor < 0:
		return Config{}, fmt.Errorf("the replication factor %d is negative", c.ReplicationFactor)
	case c.Load < 1:
		return Config{}, fmt.Errorf("the load %g is under 1", c.Load)
	}
	name := c.LeasePrefix + c.PodName
	if invalid := validation.IsDNS1123Subdomain(name); len(invalid) > 0 {
		return Config{}, fmt.Errorf("the Lease name %q: %s", name, strings.Join(invalid, ", "))
	}
	if invalid := validation.IsDNS1123Label(c.LeaseNamespace); len(invalid) > 0 {
		return Config{}, fmt.Errorf("the lease namespace %q: %s", c.LeaseNamespace, strings.Join(invalid, ", "))
	}
	return c, nil
}

// leaseName is the name of the Lease a replica keeps under c.
func (c Config) leaseName() string {
	return c.LeasePrefix + c.PodName
}

// withRingDefaults returns c with every ring parameter left at zero taking
// its default.
func (c Config) withRingDefaults() Config {
	if c.PartitionCount == 0 {
		c.PartitionCount = defaultPartitionCount
	}
	if c.ReplicationFactor == 0 {
		c.ReplicationFactor = defaultReplicationFactor
	}
	if c.Load == 0 {
		c.Load = defaultLoad
	}
	return c
}
