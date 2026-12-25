package sharding

import (
	"fmt"
	"hash/fnv"
	"slices"
	"strings"
	"testing"
)

// shardKeys returns n shard keys shaped like the keys of EtcdClusters.
func shardKeys(n int) []string {
	keys := make([]string, 0, n)
	for i := range n {
		keys = append(keys, fmt.Sprintf("team-%d/cluster-%d", i%7, i))
	}
	return keys
}

// rings returns the ring of every member, each built with the members in
// another order: what each replica of the Deployment computes for itself.
func rings(members ...string) map[string]*ring {
	views := make(map[string]*ring, len(members))
	for i, self := range members {
		// A ring is the same whatever order the members arrived in.
		order := append(slices.Clone(members[i:]), members[:i]...)
		views[self] = newRing(self, order, Config{}.withRingDefaults())
	}
	return views
}

// owner returns the members of views that own key, sorted and joined by a
// space: empty when none does, two names when both do.
func owner(views map[string]*ring, key string) string {
	var owners []string
	for member, view := range views {
		if view.owns(key) {
			owners = append(owners, member)
		}
	}
	slices.Sort(owners)
	return strings.Join(owners, " ")
}

func TestTheSameKeyBelongsToTheSameReplicaOnEveryReplica(t *testing.T) {
	views := rings("etcd-operator-a", "etcd-operator-b", "etcd-operator-c")
	for _, key := range shardKeys(1000) {
		if owners := owner(views, key); strings.Contains(owners, " ") || owners == "" {
			t.Fatalf("key %s is owned by %q, want exactly one replica", key, owners)
		}
	}
}

func TestRemovingAMemberLeavesItsKeysOwnedAndMovesNoOtherKey(t *testing.T) {
	before := rings("etcd-operator-a", "etcd-operator-b", "etcd-operator-c")
	after := rings("etcd-operator-a", "etcd-operator-b")
	var released int
	for _, key := range shardKeys(1000) {
		was, is := owner(before, key), owner(after, key)
		if strings.Contains(is, " ") || is == "" {
			t.Fatalf("key %s is owned by %q without the removed replica, want one of the others", key, is)
		}
		if is == "etcd-operator-c" {
			t.Fatalf("key %s is still owned by the removed replica", key)
		}
		if was == "etcd-operator-c" {
			released++
		} else if was != is {
			t.Fatalf("key %s moved from %s to %s, which removing etcd-operator-c did not call for", key, was, is)
		}
	}
	if released == 0 {
		t.Fatal("the removed replica owned no key, so the test proves nothing about its keys")
	}
}

// The ring moves more than the new replica's share when one is added: the
// library spreads the partitions again under its load bound, and of 1000
// keys about 600 change replica, half of them between replicas that stayed.
// Only the removed replica's keys move when one is removed.
func TestAddingAMemberMovesFewerKeysThanHashingOverTheMembersWould(t *testing.T) {
	before := rings("etcd-operator-a", "etcd-operator-b", "etcd-operator-c")
	after := rings("etcd-operator-a", "etcd-operator-b", "etcd-operator-c", "etcd-operator-d")
	hashed := []string{"etcd-operator-a", "etcd-operator-b", "etcd-operator-c", "etcd-operator-d"}
	var moved, hashedMoved, taken int
	for _, key := range shardKeys(1000) {
		was, is := owner(before, key), owner(after, key)
		if strings.Contains(is, " ") || is == "" {
			t.Fatalf("key %s is owned by %q with the added replica, want exactly one", key, is)
		}
		if was != is {
			moved++
		}
		if is == "etcd-operator-d" {
			taken++
		}
		// Where the key would go if it were hashed over the member count
		// instead: a new owner for most keys whenever the count changes.
		h := fnv.New64a()
		_, _ = h.Write([]byte(key))
		sum := h.Sum64()
		if hashed[int(sum%4)] != hashed[:3][int(sum%3)] {
			hashedMoved++
		}
	}
	if taken == 0 {
		t.Fatal("the added replica owns no key")
	}
	if moved >= hashedMoved {
		t.Fatalf("adding a replica moved %d keys of 1000, no fewer than the %d hashing over the member count moves", moved, hashedMoved)
	}
}
