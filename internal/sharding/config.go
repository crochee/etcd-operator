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

	// podNameEnv and podNamespaceEnv are how the Deployment tells a replica
	// who it is and where it runs.
	podNameEnv      = "POD_NAME"
	podNamespaceEnv = "POD_NAMESPACE"
)

// The parameters of the ring: how many partitions the shard keys are spread
// over, how many times each replica sits on the ring, and the share of the
// partitions a replica may hold at most, as a multiple of the average. They
// are compiled in rather than configured because every replica has to
// compute the same ring from the same members: a release that changes them
// ships with the Deployment scaled to 0 first, not as a rolling update.
const (
	partitionCount    = 509
	replicationFactor = 20
	load              = 1.25
)

// Config is how a replica takes part in sharding. A zero field takes its
// default.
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
}

// resolve returns c ready to run: every zero field takes its default, the pod
// name and the lease namespace come from the environment when left out, and a
// Config no replica could keep its Lease with is refused.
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
	switch {
	case c.HeartbeatInterval < 0:
		return Config{}, fmt.Errorf("the heartbeat interval %s is negative", c.HeartbeatInterval)
	case c.LeaseDuration < 0:
		return Config{}, fmt.Errorf("the lease duration %s is negative", c.LeaseDuration)
	case c.HeartbeatInterval >= c.LeaseDuration:
		return Config{}, fmt.Errorf("the lease duration %s does not outlast the heartbeat interval %s",
			c.LeaseDuration, c.HeartbeatInterval)
	}
	name := c.leaseName()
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
