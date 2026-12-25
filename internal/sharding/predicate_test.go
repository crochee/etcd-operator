package sharding

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// shard is a Sharding that computed its ring once, for the replica self over
// members: what Setup hands back once the manager runs, built without one.
func shard(self string, members ...string) *Sharding {
	s := &Sharding{}
	s.ring.Store(newRing(self, members))
	s.ready.Store(true)
	return s
}

// labelled is an object placed with the EtcdCluster its label names, whose
// shard key is key.
func labelled(key string) *corev1.Pod {
	namespace, cluster, _ := strings.Cut(key, "/")
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "db-0", Namespace: namespace, Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster}}}
}

// split returns a shard key a owns and one b owns.
func split(t *testing.T, a, b *Sharding) (mine, theirs string) {
	t.Helper()
	for _, key := range shardKeys(1000) {
		switch {
		case mine == "" && a.Owns(key):
			mine = key
		case theirs == "" && b.Owns(key):
			theirs = key
		}
		if mine != "" && theirs != "" {
			return mine, theirs
		}
	}
	t.Fatal("no key is owned by one replica and not by the other")
	return "", ""
}

// passes is whether filter lets an event of object through, by the kind of
// the event.
func passes(filter predicate.Predicate, object client.Object) map[string]bool {
	return map[string]bool{
		"create":  filter.Create(event.CreateEvent{Object: object}),
		"update":  filter.Update(event.UpdateEvent{ObjectOld: object, ObjectNew: object}),
		"delete":  filter.Delete(event.DeleteEvent{Object: object}),
		"generic": filter.Generic(event.GenericEvent{Object: object}),
	}
}

// TestThePredicatePassesTheEventsOfTheKeysAReplicaOwns: over a ring of two
// replicas, the filter of one lets through the create, update, delete and
// generic event of exactly the objects whose shard key it owns, and the
// other replica owns the rest: between them, every key has one replica that
// hears of its objects.
func TestThePredicatePassesTheEventsOfTheKeysAReplicaOwns(t *testing.T) {
	members := []string{"etcd-operator-a", "etcd-operator-b"}
	a, b := shard("etcd-operator-a", members...), shard("etcd-operator-b", members...)
	filter := a.Predicate()
	var mine, theirs int
	for _, key := range shardKeys(200) {
		object := labelled(key)
		owned := a.Owns(key)
		for kind, got := range passes(filter, object) {
			if got != owned {
				t.Errorf("the %s of %s: the filter passes it for %v, want %v", kind, key, got, owned)
			}
		}
		if owned == b.Owns(key) {
			t.Fatalf("key %s is owned by both replicas or by neither", key)
		}
		if owned {
			mine++
		} else {
			theirs++
		}
	}
	if mine == 0 || theirs == 0 {
		t.Fatalf("the keys split %d to %d: the filter of each replica has to pass some and refuse some", mine, theirs)
	}
}

// TestThePredicateJudgesAnUpdateByTheObjectAsItIsNow: a Pod relabelled from
// a cluster of this replica to one of another is not this replica's from
// that event on, and one that arrives is.
func TestThePredicateJudgesAnUpdateByTheObjectAsItIsNow(t *testing.T) {
	members := []string{"etcd-operator-a", "etcd-operator-b"}
	a, b := shard("etcd-operator-a", members...), shard("etcd-operator-b", members...)
	mine, theirs := split(t, a, b)
	filter := a.Predicate()
	if filter.Update(event.UpdateEvent{ObjectOld: labelled(mine), ObjectNew: labelled(theirs)}) {
		t.Error("an update that moves the object to another replica's shard should not pass")
	}
	if !filter.Update(event.UpdateEvent{ObjectOld: labelled(theirs), ObjectNew: labelled(mine)}) {
		t.Error("an update that moves the object to this replica's shard should pass")
	}
}

// TestThePredicateFollowsTheKeyOfTheObject: over a ring of two replicas,
// the filter of the one whose shard key is the object's lets the events of
// the object through, of every kind of object of the key table — an
// EtcdCluster another controller owns, one labelled with the cluster of
// another, a snapshot with a name too long for its Job and that Job — and
// the filter of the other lets none of them through. The key of each is the
// table's, which is also the key of the request it enqueues: a filter that
// placed an object under another key than its pass is admitted under would
// hand its request to a replica that refuses it and keep it from the one
// that owns it.
func TestThePredicateFollowsTheKeyOfTheObject(t *testing.T) {
	members := []string{"etcd-operator-a", "etcd-operator-b"}
	a, b := shard("etcd-operator-a", members...), shard("etcd-operator-b", members...)
	for _, tt := range keyTable {
		t.Run(tt.name, func(t *testing.T) {
			owner, other := a, b
			if !owner.Owns(tt.want) {
				owner, other = b, a
			}
			if !owner.Owns(tt.want) || other.Owns(tt.want) {
				t.Fatalf("the key %s is owned by both replicas or by neither", tt.want)
			}
			for kind, got := range passes(owner.Predicate(), tt.obj) {
				if !got {
					t.Errorf("the %s of an object whose shard key is %s should pass the filter of the replica that owns the key", kind, tt.want)
				}
			}
			for kind, got := range passes(other.Predicate(), tt.obj) {
				if got {
					t.Errorf("the %s of an object whose shard key is %s should not pass the filter of the replica that does not own the key", kind, tt.want)
				}
			}
		})
	}
}

// Nothing passes before the ring was computed the first time: it would hold
// this replica alone, and every object would look like this replica's.
func TestNothingPassesBeforeTheRingWasComputed(t *testing.T) {
	fresh := &Sharding{}
	if fresh.Ready() {
		t.Fatal("a Sharding no manager started reports Ready")
	}
	for kind, got := range passes(fresh.Predicate(), labelled("team-1/db")) {
		if got {
			t.Errorf("the %s should pass nothing before the ring was computed", kind)
		}
	}
}
