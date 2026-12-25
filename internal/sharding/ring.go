package sharding

import (
	"hash/fnv"
	"slices"

	"github.com/buraksezer/consistent"
)

// ring places shard keys on the alive replicas, this one among them. It is
// built anew for every change of membership and never changed after: whoever
// asks holds a complete ring.
type ring struct {
	self    string
	members []string
	owners  *consistent.Consistent
}

// newRing returns the ring of the alive members, for the replica self. The
// replica owns nothing while it is not among them: its own Lease ran out
// too, or no Lease is alive.
func newRing(self string, members []string, cfg Config) *ring {
	r := &ring{self: self, members: slices.Clone(members)}
	slices.Sort(r.members)
	if len(r.members) == 0 {
		return r
	}
	names := make([]consistent.Member, 0, len(r.members))
	for _, name := range r.members {
		names = append(names, member(name))
	}
	r.owners = consistent.New(names, consistent.Config{
		Hasher:            fnv1a{},
		PartitionCount:    cfg.PartitionCount,
		ReplicationFactor: cfg.ReplicationFactor,
		Load:              cfg.Load,
	})
	return r
}

// owns reports whether the replica the ring is of owns key.
func (r *ring) owns(key string) bool {
	if r.owners == nil {
		return false
	}
	owner := r.owners.LocateKey([]byte(key))
	return owner != nil && owner.String() == r.self
}

// fnv1a is the standard library's 64-bit FNV-1a, the hash of the ring: it
// has no seed, so every replica computes the same ring from the same members.
type fnv1a struct{}

func (fnv1a) Sum64(b []byte) uint64 {
	h := fnv.New64a()
	_, _ = h.Write(b) // hash.Hash never fails to write
	return h.Sum64()
}

// member is a replica of the ring, by pod name.
type member string

func (m member) String() string { return string(m) }
