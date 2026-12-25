package sharding

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// shard is a Sharding that computed its ring once, for the replica self over
// members: what Setup hands back once the manager runs, built without one.
func shard(self string, members ...string) *Sharding {
	s := &Sharding{cfg: Config{}.withRingDefaults()}
	s.ring.Store(newRing(self, members, s.cfg))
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
	filter := a.Predicate(Key)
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
	filter := a.Predicate(Key)
	if filter.Update(event.UpdateEvent{ObjectOld: labelled(mine), ObjectNew: labelled(theirs)}) {
		t.Error("an update that moves the object to another replica's shard should not pass")
	}
	if !filter.Update(event.UpdateEvent{ObjectOld: labelled(theirs), ObjectNew: labelled(mine)}) {
		t.Error("an update that moves the object to this replica's shard should pass")
	}
}

// TestThePredicateDecidesOnTheKeyItIsGiven: a source whose requests are
// placed under another key than the object it watches — the EtcdSnapshot
// under its own name, though the backup schedule labels it with its
// cluster — hands the filter the key of the request. The filter asks the
// function it was given and never Key.
func TestThePredicateDecidesOnTheKeyItIsGiven(t *testing.T) {
	members := []string{"etcd-operator-a", "etcd-operator-b"}
	a, b := shard("etcd-operator-a", members...), shard("etcd-operator-b", members...)
	mine, theirs := split(t, a, b)
	under := func(key string) func(client.Object) string {
		return func(client.Object) string { return key }
	}
	// An object that Key places on this replica's shard.
	object := labelled(mine)
	if a.Predicate(under(theirs)).Create(event.CreateEvent{Object: object}) {
		t.Errorf("an event whose request is placed on another replica's shard (%s) should not pass", theirs)
	}
	if !a.Predicate(under(mine)).Create(event.CreateEvent{Object: object}) {
		t.Errorf("an event whose request is placed on this replica's shard (%s) should pass", mine)
	}
}

// Nothing passes before the ring was computed the first time: it would hold
// this replica alone, and every object would look like this replica's.
func TestNothingPassesBeforeTheRingWasComputed(t *testing.T) {
	fresh := &Sharding{}
	if fresh.Ready() {
		t.Fatal("a Sharding no manager started reports Ready")
	}
	for kind, got := range passes(fresh.Predicate(Key), labelled("team-1/db")) {
		if got {
			t.Errorf("the %s should pass nothing before the ring was computed", kind)
		}
	}
}

// TestRequestKeyIsTheKeyOfTheObjectItNames: the key of a request is that of
// the object it names when the object is placed under its own name, as an
// EtcdCluster and an EtcdSnapshot are.
func TestRequestKeyIsTheKeyOfTheObjectItNames(t *testing.T) {
	req := ctrl.Request{NamespacedName: client.ObjectKey{Namespace: "team-1", Name: "db"}}
	if got := RequestKey(req); got != "team-1/db" {
		t.Errorf("RequestKey = %q, want %q", got, "team-1/db")
	}
	for _, object := range []client.Object{
		&etcdv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{Namespace: req.Namespace, Name: req.Name}},
		&etcdv1alpha1.EtcdSnapshot{ObjectMeta: metav1.ObjectMeta{Namespace: req.Namespace, Name: req.Name}},
	} {
		if got, want := RequestKey(req), Key(object); got != want {
			t.Errorf("the key of a request for %T = %q, want the key of the object %q", object, got, want)
		}
	}
}
