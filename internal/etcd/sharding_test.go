package etcd

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	cmmeta "github.com/cert-manager/cert-manager/pkg/apis/meta/v1"
	zaplog "go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/transport"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
	"github.com/crochee/etcd-operator/internal/sharding"
)

// The sharded operator: every replica computes the ring over the Leases of
// the Deployment and passes over the objects whose shard key is its own
// alone. What a pass did is read back per replica — the protocols it dialed,
// by cluster; the events it recorded, each with the object it is about; the
// objects it wrote, by name — because the reconcile counters of
// controller-runtime are one for the whole process.

// Nothing is passed over before the ring was computed the first time: it
// would hold this replica alone, and every object would look like this
// replica's. A request that comes then comes back a second later and writes
// nothing, though each of the three objects here waits for a write.
func TestNothingIsReconciledBeforeTheRingWasComputed(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 1)
	ctx := context.Background()
	fresh := h.createCluster("fresh", fmt.Sprintf(`{"version": %q, "replicas": 1}`, fleetEtcdVersion))
	if err := h.client.Delete(ctx, h.pod(&members[0]), client.GracePeriodSeconds(0)); err != nil {
		t.Fatalf("deleting the Pod of %s: %v", members[0].Name, err)
	}
	snapshot := &etcdv1alpha1.EtcdSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: objectName(t), Namespace: cluster.Namespace},
		Spec: etcdv1alpha1.EtcdSnapshotSpec{
			Cluster:     cluster.Name,
			Member:      members[0].Name,
			Destination: s3Destination("backups", "etcd/east-0.db"),
		},
	}
	if err := h.client.Create(ctx, snapshot); err != nil {
		t.Fatalf("creating the EtcdSnapshot: %v", err)
	}

	// The sharding of a manager that never started: no ring was computed.
	mgr, err := ctrl.NewManager(controlPlane(t), ctrl.Options{Metrics: metricsserver.Options{BindAddress: "0"}})
	if err != nil {
		t.Fatalf("creating the manager: %v", err)
	}
	handle, err := sharding.Setup(mgr, sharding.Config{PodName: "etcd-operator-a", LeaseNamespace: newNamespace(t, h.client)})
	if err != nil {
		t.Fatalf("setting up the sharding: %v", err)
	}
	if handle.Ready() {
		t.Fatal("the sharding of a manager that never started reports Ready")
	}
	h.reconciler.shard, h.memberReconciler.shard, h.snapshotReconciler.shard = handle, handle, handle
	writes := h.counter.writes
	for _, pass := range []struct {
		kind      string
		reconcile func(context.Context, ctrl.Request) (ctrl.Result, error)
		key       client.ObjectKey
	}{
		{"EtcdCluster", h.reconciler.Reconcile, client.ObjectKeyFromObject(fresh)},
		{"EtcdMember", h.memberReconciler.Reconcile, client.ObjectKeyFromObject(&members[0])},
		{"EtcdSnapshot", h.snapshotReconciler.Reconcile, client.ObjectKeyFromObject(snapshot)},
	} {
		result, err := pass.reconcile(ctx, ctrl.Request{NamespacedName: pass.key})
		if err != nil || result != (ctrl.Result{RequeueAfter: ringSyncRequeue}) {
			t.Errorf("a pass over %s before the ring was computed should come back in %v, got %+v, %v", pass.kind, ringSyncRequeue, result, err)
		}
	}
	if h.counter.writes != writes {
		t.Errorf("%d writes were made before the ring was computed", h.counter.writes-writes)
	}
	if stored := h.storedCluster(fresh.Namespace, fresh.Name); slices.Contains(stored.Finalizers, etcdv1alpha1.EtcdClusterFinalizer) {
		t.Error("the EtcdCluster got its finalizer before the ring was computed")
	}
	if pod := h.pod(&members[0]); pod != nil {
		t.Error("the Pod of the member was started again before the ring was computed")
	}
	if stored := h.storedSnapshot(snapshot); len(stored.Finalizers) != 0 {
		t.Error("the EtcdSnapshot got its finalizer before the ring was computed")
	}
}

// A replica is asked for nothing it does not own. With another replica in
// its ring, the events of the objects whose shard is the other replica's —
// the EtcdClusters and everything the three controllers watch of them, a
// snapshot and its Job — start no pass of the three controllers, and an
// EtcdCluster, its members and a snapshot of its own shard are passed over:
// the filter stands on every source, composed with the predicates that were
// there. The snapshot of the other shard carries the label of a cluster of
// this one, and the other way round: a snapshot is placed under its name,
// whoever owns the cluster it is of.
func TestAReplicaIsAskedForNothingItDoesNotOwn(t *testing.T) {
	f := newFleet(t, 0, 3)
	me := startLonelyReplica(t, f.namespace, f.dial)
	mine, notMine := splitNames(t, "c", me.ownsIn(f.namespace), 2)
	mineSnap, notMineSnap := splitNames(t, "snap", me.ownsIn(f.namespace), 1)

	before := readReconcileCounts(t)
	foreign := f.build(notMine[0], 3)
	f.build(notMine[1], 3)
	f.snapshotOf(notMineSnap[0], mine[0])
	churn(t, f, foreign, notMineSnap[0])
	seeNoPass(t, before, time.Second)

	// Its own shard: the three controllers are asked. The objects are created
	// as a user would, one by one, and the replica converges them itself.
	owned := readReconcileCounts(t)
	ctx := t.Context()
	for _, object := range []client.Object{
		newClusterUnstructured(t, f.namespace, mine[0], fmt.Sprintf(`{"version": %q, "replicas": 1}`, fleetEtcdVersion)),
		&etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{Name: mine[0] + "-join", Namespace: f.namespace,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: mine[0]}}},
		&etcdv1alpha1.EtcdSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: mineSnap[0], Namespace: f.namespace, Labels: map[string]string{
				etcdv1alpha1.EtcdClusterLabel: notMine[0], etcdv1alpha1.EtcdMemberLabel: notMine[0] + "-0"}},
			Spec: etcdv1alpha1.EtcdSnapshotSpec{
				Cluster: notMine[0], Member: notMine[0] + "-0", Destination: s3Destination("backups", "etcd/"+mineSnap[0]+".db")},
		},
	} {
		if err := f.client.Create(ctx, object); err != nil {
			t.Fatalf("creating %T %s: %v", object, object.GetName(), err)
		}
	}
	err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, barrierTimeout, true,
		func(context.Context) (bool, error) {
			passes := readReconcileCounts(t).since(owned)
			return passes["etcdcluster"] > 0 && passes["etcdmember"] > 0 && passes["etcdsnapshot"] > 0, nil
		})
	if err != nil {
		t.Fatalf("the replica was not asked for the objects of its own shard: %v", readReconcileCounts(t).since(owned))
	}
}

// A member is placed with its cluster, but a label that names another
// cluster sends its events to the replica of that cluster's shard: that
// replica puts the label of its owner back, and there it stops. The member
// is its cluster's again, and a cluster that is not this replica's is not
// passed over here, though the member needs it: the patch wakes the replica
// of the cluster, and none runs here.
func TestAMemberIsHandedBackOnceItsLabelNamesItsClusterAgain(t *testing.T) {
	f := newFleet(t, 0, 3)
	c := f.client
	me := startLonelyReplica(t, f.namespace, f.dial)
	mine, notMine := splitNames(t, "c", me.ownsIn(f.namespace), 2)
	before := readReconcileCounts(t)
	foreign := f.build(notMine[0], 3)
	seeNoPass(t, before, 300*time.Millisecond)
	if me.wroteAbout(notMine[0]) != 0 {
		t.Fatalf("the replica wrote %d times to a cluster that is not its own", me.wroteAbout(notMine[0]))
	}

	// The member needs a write: the role label of its Pod is not what its
	// state says.
	member := foreign.members[0]
	pod := &corev1.Pod{}
	f.get(pod, member.Name)
	patched := pod.DeepCopy()
	patched.Labels[etcdv1alpha1.EtcdMemberRoleLabel] = etcdv1alpha1.EtcdRoleLearner
	if err := c.Patch(t.Context(), patched, client.MergeFrom(pod)); err != nil {
		t.Fatalf("putting a wrong role label on the Pod of %s: %v", member.Name, err)
	}
	// The label of the member names a shard that is this replica's; no
	// cluster of that name exists.
	tampered := member.DeepCopy()
	tampered.Labels[etcdv1alpha1.EtcdClusterLabel] = mine[1]
	if err := c.Patch(t.Context(), tampered, client.MergeFrom(member)); err != nil {
		t.Fatalf("changing the cluster label of EtcdMember %s: %v", member.Name, err)
	}
	// The label is back, and that is the replica's one write about the
	// cluster. What follows is for the replica of the member's cluster, and
	// none runs: nothing else is written, for the whole second the events of
	// the patch take to reach the controllers.
	err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, barrierTimeout, true,
		func(ctx context.Context) (bool, error) {
			stored := &etcdv1alpha1.EtcdMember{}
			err := c.Get(ctx, client.ObjectKeyFromObject(member), stored)
			return err == nil && stored.Labels[etcdv1alpha1.EtcdClusterLabel] == notMine[0], client.IgnoreNotFound(err)
		})
	if err != nil {
		t.Fatalf("the label of EtcdMember %s was not put back: %v", member.Name, err)
	}
	if wrote := me.wroteAbout(notMine[0]); wrote != 1 {
		t.Errorf("putting the label back should be the replica's one write about %s, made %d", notMine[0], wrote)
	}
	wrote := me.wroteAbout(notMine[0])
	if err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, time.Second, true,
		func(context.Context) (bool, error) {
			return me.wroteAbout(notMine[0]) != wrote, nil
		}); err == nil {
		t.Errorf("the replica went on passing over the member once its label named its cluster again: %d writes about %s, were %d",
			me.wroteAbout(notMine[0]), notMine[0], wrote)
	}
	f.get(pod, member.Name)
	if pod.Labels[etcdv1alpha1.EtcdMemberRoleLabel] != etcdv1alpha1.EtcdRoleLearner {
		t.Errorf("the role label of the Pod is for the replica of the member's cluster to put right, got %q", pod.Labels[etcdv1alpha1.EtcdMemberRoleLabel])
	}
}

// Two replicas of the operator in one process, each with its own Lease and
// ring, over one control plane. Every cluster converges to Ready, and each
// is one replica's — the one whose shard the ring puts it on, which does not
// split evenly — for its passes, its events and its writes; the other has
// nothing of it.
func TestOneReplicaReconcilesACluster(t *testing.T) {
	const candidates = 64
	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	leaseNamespace := newNamespace(t, c)
	s := newStorm(t, c, namespace, candidates, 0)
	runWorld(t, s)

	// Both rings hold both replicas before a cluster exists: one created
	// while a replica still sees itself alone is on two shards, for a moment.
	const a, b = "etcd-operator-a", "etcd-operator-b"
	first := startReplica(t, namespace, sharding.Config{PodName: a, LeaseNamespace: leaseNamespace}, s.dial)
	second := startReplica(t, namespace, sharding.Config{PodName: b, LeaseNamespace: leaseNamespace}, s.dial, a, b)
	awaitRing(t, first.shard, a, b)
	replicas := []*replica{first, second}
	ownerOf := func(name string) *replica {
		t.Helper()
		for _, r := range replicas {
			if r.owns(namespace, name) {
				return r
			}
		}
		t.Fatalf("no replica owns %s", name)
		return nil
	}
	otherOf := func(name string) *replica {
		if ownerOf(name) == first {
			return second
		}
		return first
	}
	request := func(name string) ctrl.Request {
		return ctrl.Request{NamespacedName: client.ObjectKey{Namespace: namespace, Name: name}}
	}

	// The ring decides which clusters are whose, and not evenly: three a
	// side, found among the names the storm answers for.
	owned := map[string]*replica{}
	for _, r := range replicas {
		names, _ := splitNames(t, "c", r.ownsIn(namespace), 3)
		for _, name := range names {
			owned[name] = r
			if err := c.Create(t.Context(), newClusterUnstructured(t, namespace, name,
				fmt.Sprintf(`{"version": %q, "replicas": 3}`, stormEtcdVersion))); err != nil {
				t.Fatalf("creating EtcdCluster %s: %v", name, err)
			}
		}
	}
	awaitReady(t, c, namespace, slices.Sorted(maps.Keys(owned)))
	// alone fails unless every cluster is its owner's alone: dialed, recorded
	// and written by it, and by the other replica not at all.
	alone := func(t *testing.T) {
		t.Helper()
		for _, name := range slices.Sorted(maps.Keys(owned)) {
			owner, other := owned[name], otherOf(name)
			if owner.dialled(name) == 0 || owner.eventsAbout(name) == 0 || owner.wroteAbout(name) == 0 {
				t.Errorf("%s owns EtcdCluster %s and left no dial, event or write on it: %d, %d, %d",
					owner.pod, name, owner.dialled(name), owner.eventsAbout(name), owner.wroteAbout(name))
			}
			if other.dialled(name) != 0 || other.eventsAbout(name) != 0 || other.wroteAbout(name) != 0 {
				t.Errorf("%s does not own EtcdCluster %s and still left %d dials, %d events, %d writes on it",
					other.pod, name, other.dialled(name), other.eventsAbout(name), other.wroteAbout(name))
			}
		}
	}
	alone(t)
	// clustersOf returns the clusters of the shard of the replica, by name.
	clustersOf := func(r *replica) []string {
		t.Helper()
		var names []string
		for _, name := range slices.Sorted(maps.Keys(owned)) {
			if owned[name] == r {
				names = append(names, name)
			}
		}
		if len(names) == 0 {
			t.Fatalf("no cluster is %s's", r.pod)
		}
		return names
	}
	firstSnaps, secondSnaps := splitNames(t, "snap", first.ownsIn(namespace), 2)

	t.Run("a member a user created by hand", func(t *testing.T) {
		cluster := clustersOf(first)[0]
		owner, other := owned[cluster], otherOf(cluster)
		manual := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{
			Name: cluster + "-join", Namespace: namespace, Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster}}}
		if err := c.Create(t.Context(), manual); err != nil {
			t.Fatalf("creating EtcdMember %s: %v", manual.Name, err)
		}
		// It joins as any member does: the cluster is Ready with four.
		awaitReadyWith(t, c, namespace, cluster, 4)
		if other.wroteAbout(manual.Name) != 0 || other.eventsAbout(manual.Name) != 0 {
			t.Errorf("%s does not own EtcdMember %s and left %d writes and %d events on it",
				other.pod, manual.Name, other.wroteAbout(manual.Name), other.eventsAbout(manual.Name))
		}
		if owner.wroteAbout(manual.Name) == 0 || owner.eventsAbout(manual.Name) == 0 {
			t.Errorf("%s owns EtcdMember %s and left %d writes and %d events on it, want some: it joined",
				owner.pod, manual.Name, owner.wroteAbout(manual.Name), owner.eventsAbout(manual.Name))
		}
		alone(t)
	})

	t.Run("a snapshot and its Job", func(t *testing.T) {
		// A snapshot is placed under its name: one of each shard, each of a
		// cluster of the other's, so that neither follows its cluster.
		ofFirst, ofSecond := clustersOf(first)[0], clustersOf(second)[0]
		snapshots := map[string]*replica{firstSnaps[0]: first, secondSnaps[0]: second}
		for name, owner := range snapshots {
			cluster := ofSecond
			if owner == second {
				cluster = ofFirst
			}
			if err := c.Create(t.Context(), &etcdv1alpha1.EtcdSnapshot{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, Labels: map[string]string{
					etcdv1alpha1.EtcdClusterLabel: cluster, etcdv1alpha1.EtcdMemberLabel: cluster + "-0"}},
				Spec: etcdv1alpha1.EtcdSnapshotSpec{
					Cluster: cluster, Member: cluster + "-0", Destination: s3Destination("backups", "etcd/"+name+".db")},
			}); err != nil {
				t.Fatalf("creating EtcdSnapshot %s: %v", name, err)
			}
		}
		for _, name := range slices.Sorted(maps.Keys(snapshots)) {
			owner, other := snapshots[name], otherOf(name)
			awaitObject(t, c, &batchv1.Job{}, namespace, name)
			// The Job finishes, as the Job controller and kubelet have it:
			// its event wakes the same replica, which reports it once.
			finishJob(t, c, namespace, name)
			awaitSnapshotPhase(t, c, namespace, name, etcdv1alpha1.EtcdSnapshotPhaseSucceeded)
			if owner.eventsAbout(name) != 1 || other.eventsAbout(name) != 0 {
				t.Errorf("EtcdSnapshot %s succeeded: %s recorded %d events about it and %s %d, want one and none",
					name, owner.pod, owner.eventsAbout(name), other.pod, other.eventsAbout(name))
			}
			if owner.wroteAbout(name) == 0 || other.wroteAbout(name) != 0 {
				t.Errorf("EtcdSnapshot %s: %s wrote %d times to it or its Job and %s %d, want some and none",
					name, owner.pod, owner.wroteAbout(name), other.pod, other.wroteAbout(name))
			}
		}
		alone(t)
	})

	t.Run("a replica handed a request it does not own", func(t *testing.T) {
		ctx := t.Context()
		// Two objects whose replica's pass comes back with a requeue and
		// writes nothing: a cluster deleting under another finalizer, and a
		// snapshot whose Job has not finished. Both are the first replica's.
		held := clustersOf(first)[0]
		stored := &etcdv1alpha1.EtcdCluster{}
		fetch(t, c, stored, namespace, held)
		stored.Finalizers = append(slices.Clone(stored.Finalizers), "example.com/hold")
		if err := c.Update(ctx, stored); err != nil {
			t.Fatalf("holding EtcdCluster %s back: %v", held, err)
		}
		if err := c.Delete(ctx, stored); err != nil {
			t.Fatalf("deleting EtcdCluster %s: %v", held, err)
		}
		unfinished := firstSnaps[1]
		others := clustersOf(second)
		if err := c.Create(ctx, &etcdv1alpha1.EtcdSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: unfinished, Namespace: namespace},
			Spec: etcdv1alpha1.EtcdSnapshotSpec{
				Cluster: others[1], Member: others[1] + "-0", Destination: s3Destination("backups", "etcd/x.db")},
		}); err != nil {
			t.Fatalf("creating EtcdSnapshot %s: %v", unfinished, err)
		}
		awaitSnapshotPhase(t, c, namespace, unfinished, etcdv1alpha1.EtcdSnapshotPhaseRunning)
		// The second replica sees both as they are.
		seen := func(object client.Object, asIs func() bool) {
			t.Helper()
			if err := wait.PollUntilContextTimeout(ctx, 20*time.Millisecond, barrierTimeout, true,
				func(ctx context.Context) (bool, error) {
					return second.options.Client.Get(ctx, client.ObjectKeyFromObject(object), object) == nil && asIs(), nil
				}); err != nil {
				t.Fatalf("the second replica never saw the %T %s as it is", object, object.GetName())
			}
		}
		deleting := &etcdv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: held}}
		seen(deleting, func() bool { return !deleting.DeletionTimestamp.IsZero() })
		running := &etcdv1alpha1.EtcdSnapshot{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: unfinished}}
		seen(running, func() bool { return running.Status.Phase == etcdv1alpha1.EtcdSnapshotPhaseRunning })

		// Handed the requests all the same, it returns at once: no requeue,
		// and nothing written.
		wrote := second.writes.total()
		for _, pass := range []struct {
			kind      string
			reconcile func(context.Context, ctrl.Request) (ctrl.Result, error)
			name      string
		}{
			{"EtcdCluster", (&EtcdClusterReconciler{Options: second.options}).Reconcile, held},
			{"EtcdMember", (&EtcdMemberReconciler{Options: second.options}).Reconcile, held + "-0"},
			{"EtcdSnapshot", (&EtcdSnapshotReconciler{Options: second.options}).Reconcile, unfinished},
		} {
			result, err := pass.reconcile(ctx, request(pass.name))
			if err != nil || result != (ctrl.Result{}) {
				t.Errorf("a pass of a replica that does not own %s %s should end at once, got %+v, %v", pass.kind, pass.name, result, err)
			}
		}
		if second.writes.total() != wrote {
			t.Errorf("a replica that does not own the objects wrote %d times", second.writes.total()-wrote)
		}
		// The same passes, with the ring of the replica that owns the
		// objects, come back with a requeue and write nothing either: it is
		// the ring that sent the others home.
		owning := second.options
		owning.shard = first.shard
		now := time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)
		owning.Now = func() time.Time { return now }
		want := settledWait(namespace+"/"+held, defaultSettledRequeue, now)
		if result, err := (&EtcdClusterReconciler{Options: owning}).Reconcile(ctx, request(held)); err != nil || result.RequeueAfter != want {
			t.Errorf("the pass over the held EtcdCluster with its replica's ring should come back at its slot %v, got %+v, %v", want, result, err)
		}
		if result, err := (&EtcdSnapshotReconciler{Options: owning}).Reconcile(ctx, request(unfinished)); err != nil || result.RequeueAfter != memberRequeue {
			t.Errorf("the pass over the running EtcdSnapshot with its replica's ring should come back after %v, got %+v, %v", memberRequeue, result, err)
		}
		if second.writes.total() != wrote {
			t.Errorf("the passes with the ring of the owner wrote %d times", second.writes.total()-wrote)
		}
		alone(t)
	})
}

// An EtcdCluster is its own shard whatever it carries: one a controller owns
// — a kcm Cluster, say — and one carrying the cluster label of another are
// passed over by the replica whose shard their name is, and by the other
// never. Their events used to be filtered out by that replica, which placed
// the object under the owner's or the label's shard, and enqueued for the
// other, which refused them at the entry of its pass: nobody passed over
// them.
func TestAClusterIsReconciledByTheReplicaThatOwnsItsNameWhateverItCarries(t *testing.T) {
	const candidates = 32
	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	leaseNamespace := newNamespace(t, c)
	s := newStorm(t, c, namespace, candidates, 0)
	runWorld(t, s)

	const a, b = "etcd-operator-a", "etcd-operator-b"
	first := startReplica(t, namespace, sharding.Config{PodName: a, LeaseNamespace: leaseNamespace}, s.dial)
	second := startReplica(t, namespace, sharding.Config{PodName: b, LeaseNamespace: leaseNamespace}, s.dial, a, b)
	awaitRing(t, first.shard, a, b)

	// For each replica, two clusters its shard holds by name: the first owned
	// by a controller and the second labelled with the cluster of another,
	// each placed on the other replica's shard by what it carries. The owner
	// is a ConfigMap the API server gave a UID.
	clusters := map[string]*replica{}
	placed := map[string]string{}
	ctx := t.Context()
	for _, r := range []*replica{first, second} {
		other := r.other(first, second)
		mine, _ := splitNames(t, "c", r.ownsIn(namespace), 2)
		foreign, _ := splitNames(t, "x", other.ownsIn(namespace), 2)
		owner := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: foreign[0], Namespace: namespace}}
		if err := c.Create(ctx, owner); err != nil {
			t.Fatalf("creating the ConfigMap %s: %v", owner.Name, err)
		}
		// Both are created carrying what places them on the other's shard,
		// so that no event of theirs reaches their owner before the fix.
		owned := newClusterUnstructured(t, namespace, mine[0], fmt.Sprintf(`{"version": %q, "replicas": 1}`, stormEtcdVersion))
		owned.SetOwnerReferences([]metav1.OwnerReference{{
			APIVersion: "v1", Kind: "ConfigMap", Name: owner.Name, UID: owner.UID, Controller: ptr.To(true)}})
		labelled := newClusterUnstructured(t, namespace, mine[1], fmt.Sprintf(`{"version": %q, "replicas": 1}`, stormEtcdVersion))
		labelled.SetLabels(map[string]string{etcdv1alpha1.EtcdClusterLabel: foreign[1]})
		for _, cluster := range []*unstructured.Unstructured{owned, labelled} {
			clusters[cluster.GetName()] = r
			if err := c.Create(ctx, cluster); err != nil {
				t.Fatalf("creating EtcdCluster %s: %v", cluster.GetName(), err)
			}
		}
		placed[mine[0]], placed[mine[1]] = owner.Name, foreign[1]
	}
	for name, by := range placed {
		// What the cluster carries names a shard that is not its owner's:
		// before, that was the shard its events were filtered by.
		if clusters[name].owns(namespace, by) {
			t.Fatalf("test bug: %s, which EtcdCluster %s is placed under, is on the shard of its owner %s", by, name, clusters[name].pod)
		}
	}

	awaitReady(t, c, namespace, slices.Sorted(maps.Keys(clusters)))
	for _, name := range slices.Sorted(maps.Keys(clusters)) {
		owner, other := clusters[name], clusters[name].other(first, second)
		if owner.dialled(name) == 0 || owner.wroteAbout(name) == 0 {
			t.Errorf("%s owns EtcdCluster %s by its name and left %d dials and %d writes on it, want some",
				owner.pod, name, owner.dialled(name), owner.wroteAbout(name))
		}
		if other.dialled(name) != 0 || other.wroteAbout(name) != 0 || other.eventsAbout(name) != 0 {
			t.Errorf("%s does not own EtcdCluster %s by its name and still left %d dials, %d writes and %d events on it",
				other.pod, name, other.dialled(name), other.wroteAbout(name), other.eventsAbout(name))
		}
	}
}

// takeoverClusters is how many settled clusters the takeover tests build
// before any replica starts: enough that every ring of two or three replicas
// hands each of them some.
const takeoverClusters = 16

// A replica that comes to own a cluster starts passing over it with no event
// to wake it, and what its pass finds is what etcd says. Replica a owns
// settled clusters; a NOSPACE alarm goes up in the etcd of one of them that a
// does not see — its dial hides the alarms, as if they went up while a was
// on its way out — and a's Lease is deleted, no heartbeat to bring it back.
// Both rings lose a; b lists the clusters from its cache and enqueues them,
// and its pass over the alarmed one finds the alarm and remediates it.
// Nothing of the cluster changed in Kubernetes from the alarm going up to
// its remediation, and a, whose ring no longer holds itself, passes over
// the cluster no more.
func TestAReplicaTakesOverTheClustersOfTheReplicaWhoseLeaseWasDeleted(t *testing.T) {
	const a, b = "etcd-operator-a", "etcd-operator-b"
	f := newFleet(t, takeoverClusters, 1)
	c := f.client
	leaseNamespace := newNamespace(t, c)
	// The Lease of a is deleted by the test and nothing brings it back: its
	// heartbeat is an hour away, and its Lease would run out no sooner.
	first := startReplicaWith(t, f.namespace, sharding.Config{PodName: a, LeaseNamespace: leaseNamespace, LeasePrefix: "shard-",
		HeartbeatInterval: time.Hour, LeaseDuration: 2 * time.Hour}, deafToAlarms(f.dial), settledEverySecond)
	second := startReplicaWith(t, f.namespace, sharding.Config{PodName: b, LeaseNamespace: leaseNamespace, LeasePrefix: "shard-"},
		f.dial, settledEverySecond, a, b)
	awaitRing(t, first.shard, a, b)
	mine, yours := f.clustersOf(first), f.clustersOf(second)
	awaitDials(t, first, mine...)
	awaitDials(t, second, yours...)
	for _, name := range mine {
		if second.dialled(name) != 0 {
			t.Errorf("%s does not own EtcdCluster %s and dialed it %d times", second.pod, name, second.dialled(name))
		}
	}

	// The alarm goes up in etcd alone. a, which owns the cluster, passes over
	// it again and again and leaves the alarm be: it does not see it, and
	// Kubernetes is told nothing of the alarm.
	held := f.byName[mine[0]]
	before := &etcdv1alpha1.EtcdCluster{}
	fetch(t, c, before, f.namespace, held.cluster.Name)
	armAlarm(t, held.protocol, "NOSPACE")
	awaitDialsBeyond(t, first, map[string]int{held.cluster.Name: first.dialled(held.cluster.Name)}, 1, held.cluster.Name)
	after := &etcdv1alpha1.EtcdCluster{}
	fetch(t, c, after, f.namespace, held.cluster.Name)
	if after.ResourceVersion != before.ResourceVersion {
		t.Errorf("the alarm of %s should change nothing in Kubernetes, and EtcdCluster went from %s to %s",
			held.cluster.Name, before.ResourceVersion, after.ResourceVersion)
	}
	if armed := alarmsOf(held.protocol); len(armed) != 1 {
		t.Fatalf("the alarm of %s should be armed while %s owns the cluster, got %v", held.cluster.Name, a, armed)
	}

	// a's Lease is deleted; both rings lose a, and b's takes its clusters.
	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: "shard-" + a, Namespace: leaseNamespace}}
	if err := c.Delete(t.Context(), lease); err != nil {
		t.Fatalf("deleting the Lease of %s: %v", a, err)
	}
	awaitRing(t, first.shard, b)
	awaitRing(t, second.shard, b)
	// b's pass over the cluster found the alarm and remediated it, with no
	// event of the cluster to wake it: the alarm is etcd's alone.
	awaitDisarmed(t, held.protocol)
	if second.dialled(held.cluster.Name) == 0 {
		t.Errorf("%s took EtcdCluster %s over and never dialed it", second.pod, held.cluster.Name)
	}
	// Every cluster of a's is b's now, and b passed over each.
	awaitDials(t, second, mine...)
	for _, name := range yours {
		if !second.owns(f.namespace, name) {
			t.Errorf("EtcdCluster %s was %s's and its ring no longer holds it", name, second.pod)
		}
	}
	// a's ring holds b alone: a requeue it still holds for a cluster comes
	// back to a replica that does not own it, and ends there.
	stale := first.dialled(held.cluster.Name)
	if err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, 3*time.Second, true,
		func(context.Context) (bool, error) {
			return first.dialled(held.cluster.Name) != stale, nil
		}); err == nil {
		t.Errorf("%s lost its Lease and still dialed EtcdCluster %s: %d dials, were %d",
			first.pod, held.cluster.Name, first.dialled(held.cluster.Name), stale)
	}
	// The pass after the disarm reports the cluster Ready with no
	// maintenance, as its owner does after a remediation.
	stored := &etcdv1alpha1.EtcdCluster{}
	if err := wait.PollUntilContextTimeout(t.Context(), 100*time.Millisecond, 2*barrierTimeout, true,
		func(ctx context.Context) (bool, error) {
			err := c.Get(ctx, client.ObjectKeyFromObject(held.cluster), stored)
			return err == nil && isReady(stored) && stored.Status.Maintenance == nil, client.IgnoreNotFound(err)
		}); err != nil {
		t.Fatalf("EtcdCluster %s should be Ready with no maintenance once the alarm was remediated, got %+v",
			held.cluster.Name, stored.Status)
	}
}

// From two replicas to three with the managers running, and back to two: the
// ring changes under them. Every cluster ends with exactly one owner, the
// replica whose shard the ring puts it on, and none is left unmanaged: the
// owner after each change passed over each cluster, the ones that moved with
// no event of them to wake it. Once the ring is stable, each cluster is
// passed over by its owner alone. The third replica stops gracefully: it
// releases its Lease at once, long before it would run out, and the clusters
// that were its go back to the other two.
func TestAThirdReplicaTakesItsShareAndNoClusterIsLeftUnmanaged(t *testing.T) {
	const a, b, c = "etcd-operator-a", "etcd-operator-b", "etcd-operator-c"
	f := newFleet(t, takeoverClusters, 1)
	leaseNamespace := newNamespace(t, f.client)
	shard := func(pod string) sharding.Config {
		return sharding.Config{PodName: pod, LeaseNamespace: leaseNamespace, LeasePrefix: "shard-"}
	}
	first := startReplicaWith(t, f.namespace, shard(a), f.dial, settledEverySecond)
	second := startReplicaWith(t, f.namespace, shard(b), f.dial, settledEverySecond, a, b)
	awaitRing(t, first.shard, a, b)
	replicas := []*replica{first, second}
	all := f.clusterNames()
	before := ownersOf(t, replicas, f.namespace, all)
	for _, r := range replicas {
		awaitDials(t, r, ownedBy(before, r)...)
	}
	past := dialsOf(replicas, all)

	third := startReplicaWith(t, f.namespace, shard(c), f.dial, settledEverySecond, a, b, c)
	awaitRing(t, first.shard, a, b, c)
	awaitRing(t, second.shard, a, b, c)
	replicas = append(replicas, third)
	// Exactly one of the three rings holds each cluster, and its replica
	// passed over the cluster since the ring changed: one that moved was
	// enqueued by the replica it came to, which had no requeue of it and no
	// event of it.
	after := ownersOf(t, replicas, f.namespace, all)
	moved := 0
	for _, name := range all {
		awaitDialsBeyond(t, after[name], past[after[name]], 1, name)
		if before[name] != after[name] {
			moved++
		}
	}
	if moved == 0 {
		t.Fatalf("no cluster moved when %s joined the ring", c)
	}
	// Two settled passes of every cluster later, a requeue the change made
	// stale has come back to a replica the cluster is no longer's, and was
	// refused at the entry of its pass. From then on, over two passes more,
	// each cluster is passed over by its owner alone.
	settled := dialsOf(replicas, all)
	for _, r := range replicas {
		awaitDialsBeyond(t, r, settled[r], 2, ownedBy(after, r)...)
	}
	start := dialsOf(replicas, all)
	for _, r := range replicas {
		awaitDialsBeyond(t, r, start[r], 2, ownedBy(after, r)...)
	}
	end := dialsOf(replicas, all)
	for _, name := range all {
		for _, r := range replicas {
			passes := end[r][name] - start[r][name]
			switch {
			case r == after[name] && passes == 0:
				t.Errorf("%s owns EtcdCluster %s and did not pass over it once the ring was stable", r.pod, name)
			case r != after[name] && passes != 0:
				t.Errorf("%s does not own EtcdCluster %s, %s does, and passed over it %d times once the ring was stable",
					r.pod, name, after[name].pod, passes)
			}
		}
	}

	// The third replica stops: its Lease is gone with it, and both rings lose
	// it — within the barrier, not the 30 seconds its Lease had left. Each
	// cluster that was its is passed over by the replica it came to, which
	// held no requeue of it.
	past = dialsOf(replicas[:2], all)
	wasThirds := ownedBy(after, third)
	if err := third.stop(); err != nil {
		t.Fatalf("stopping %s: %v", c, err)
	}
	err := f.client.Get(t.Context(), client.ObjectKey{Namespace: leaseNamespace, Name: "shard-" + c}, &coordinationv1.Lease{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("the Lease of %s should be released once it stopped, got %v", c, err)
	}
	awaitRing(t, first.shard, a, b)
	awaitRing(t, second.shard, a, b)
	left := ownersOf(t, replicas[:2], f.namespace, all)
	for _, name := range wasThirds {
		awaitDialsBeyond(t, left[name], past[left[name]], 1, name)
	}
}

// A member a user created by hand is passed over by the replica of its
// cluster alone, and a snapshot by the replica of its own name alone, with
// the Job it runs: before a move and after it. The replica that owns them
// loses its Lease, no heartbeat bringing it back; the other takes the
// cluster, the member and the snapshots over, and goes on where the first
// stood — the Job of the running snapshot finishes and the one that waited
// behind it starts — and the first writes about none of them again.
func TestAManualMemberAndASnapshotFollowTheirShardThroughAMove(t *testing.T) {
	const a, b = "etcd-operator-a", "etcd-operator-b"
	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	leaseNamespace := newNamespace(t, c)
	s := newStorm(t, c, namespace, takeoverClusters, 0)
	runWorld(t, s)
	// The Lease of a is deleted by the test and nothing brings it back: its
	// heartbeat is an hour away, and its Lease would run out no sooner.
	first := startReplicaWith(t, namespace, sharding.Config{PodName: a, LeaseNamespace: leaseNamespace, LeasePrefix: "shard-",
		HeartbeatInterval: time.Hour, LeaseDuration: 2 * time.Hour}, s.dial, settledEverySecond)
	second := startReplicaWith(t, namespace, sharding.Config{PodName: b, LeaseNamespace: leaseNamespace, LeasePrefix: "shard-"},
		s.dial, settledEverySecond, a, b)
	awaitRing(t, first.shard, a, b)
	mine, yours := splitNames(t, "c", first.ownsIn(namespace), 2)
	ctx := t.Context()
	for _, name := range []string{mine[0], mine[1], yours[0]} {
		if err := c.Create(ctx, newClusterUnstructured(t, namespace, name,
			fmt.Sprintf(`{"version": %q, "replicas": 1}`, stormEtcdVersion))); err != nil {
			t.Fatalf("creating EtcdCluster %s: %v", name, err)
		}
	}
	awaitReady(t, c, namespace, []string{mine[0], mine[1], yours[0]})

	// The member a user created by hand joins its cluster, and a alone writes
	// about it and records its joining: b is not asked for it.
	manual := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{
		Name: mine[0] + "-join", Namespace: namespace, Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: mine[0]}}}
	if err := c.Create(ctx, manual); err != nil {
		t.Fatalf("creating EtcdMember %s: %v", manual.Name, err)
	}
	awaitReadyWith(t, c, namespace, mine[0], 2)
	// Two snapshots of one cluster: the first runs its Job, the second waits
	// behind it. a alone writes about both and their Jobs.
	snaps, _ := splitNames(t, "snap", first.ownsIn(namespace), 2)
	running, waiting := snaps[0], snaps[1]
	for _, name := range snaps {
		if err := c.Create(ctx, &etcdv1alpha1.EtcdSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, Labels: map[string]string{
				etcdv1alpha1.EtcdClusterLabel: mine[1], etcdv1alpha1.EtcdMemberLabel: mine[1] + "-0"}},
			Spec: etcdv1alpha1.EtcdSnapshotSpec{
				Cluster: mine[1], Member: mine[1] + "-0", Destination: s3Destination("backups", "etcd/"+name+".db")},
		}); err != nil {
			t.Fatalf("creating EtcdSnapshot %s: %v", name, err)
		}
	}
	awaitSnapshotPhase(t, c, namespace, running, etcdv1alpha1.EtcdSnapshotPhaseRunning)
	awaitObject(t, c, &batchv1.Job{}, namespace, running)
	awaitSnapshotPhase(t, c, namespace, waiting, etcdv1alpha1.EtcdSnapshotPhasePending)
	behind := &etcdv1alpha1.EtcdSnapshot{}
	fetch(t, c, behind, namespace, waiting)
	if behind.Status.Reason != etcdv1alpha1.ReasonSnapshotAnotherRunning {
		t.Fatalf("EtcdSnapshot %s should wait behind %s, got %+v", waiting, running, behind.Status)
	}
	for _, name := range []string{manual.Name, running, waiting} {
		if second.wroteAbout(name) != 0 || second.eventsAbout(name) != 0 {
			t.Errorf("%s does not own %s and left %d writes and %d events on it, want none",
				second.pod, name, second.wroteAbout(name), second.eventsAbout(name))
		}
	}
	// A snapshot records an event with its outcome alone.
	if first.wroteAbout(manual.Name) == 0 || first.eventsAbout(manual.Name) == 0 {
		t.Errorf("%s owns EtcdMember %s and left %d writes and %d events on it, want some", first.pod, manual.Name,
			first.wroteAbout(manual.Name), first.eventsAbout(manual.Name))
	}
	for _, name := range snaps {
		if first.wroteAbout(name) == 0 {
			t.Errorf("%s owns EtcdSnapshot %s and left %d writes on it and its Job, want some", first.pod, name, first.wroteAbout(name))
		}
	}

	// a's Lease is deleted; both rings lose a, and b's takes everything over.
	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: "shard-" + a, Namespace: leaseNamespace}}
	if err := c.Delete(ctx, lease); err != nil {
		t.Fatalf("deleting the Lease of %s: %v", a, err)
	}
	awaitRing(t, first.shard, b)
	awaitRing(t, second.shard, b)
	replicas := []*replica{first, second}
	// The cluster, with the member a user created by hand, and the two
	// snapshots are b's now.
	for _, name := range []string{mine[0], mine[1], running, waiting} {
		if owner := ownerOf(t, replicas, namespace, name); owner != second {
			t.Fatalf("%s owns %s after the move, want %s", owner.pod, name, second.pod)
		}
	}
	// Two settled passes of the clusters later, a pass of a in flight when
	// its ring changed is over, and from here on a writes about none of them.
	awaitDialsBeyond(t, second, nil, 2, mine[0], mine[1])
	wrote := map[string]int{}
	for _, name := range []string{mine[0], running, waiting} {
		wrote[name] = first.wroteAbout(name)
	}

	// The Job of the running snapshot finishes: its event is b's alone, and b
	// reports it. The snapshot that waited behind it is started by b, which
	// holds its requeue since the takeover.
	finishJob(t, c, namespace, running)
	awaitSnapshotPhase(t, c, namespace, running, etcdv1alpha1.EtcdSnapshotPhaseSucceeded)
	awaitObject(t, c, &batchv1.Job{}, namespace, waiting)
	awaitSnapshotPhase(t, c, namespace, waiting, etcdv1alpha1.EtcdSnapshotPhaseRunning)
	// The Pod of the member a user created by hand goes, and b starts it
	// again: the cluster is Ready with its two members as before.
	pod := &corev1.Pod{}
	fetch(t, c, pod, namespace, manual.Name)
	if err := c.Delete(ctx, pod, client.GracePeriodSeconds(0)); err != nil {
		t.Fatalf("deleting the Pod of EtcdMember %s: %v", manual.Name, err)
	}
	awaitObject(t, c, &corev1.Pod{}, namespace, manual.Name)
	awaitReadyWith(t, c, namespace, mine[0], 2)
	for _, name := range []string{mine[0], running, waiting} {
		if first.wroteAbout(name) != wrote[name] {
			t.Errorf("%s lost its Lease and wrote %d times about %s, were %d", first.pod, first.wroteAbout(name), name, wrote[name])
		}
		if second.wroteAbout(name) == 0 {
			t.Errorf("%s took %s over and never wrote about it", second.pod, name)
		}
	}
	if second.dialled(mine[0]) == 0 || second.dialled(mine[1]) == 0 {
		t.Errorf("%s took the clusters of %s over and dialed them %d and %d times", second.pod, a,
			second.dialled(mine[0]), second.dialled(mine[1]))
	}
}

// A shard takeover logs one line — the members of the ring and what it handed
// over of each kind — and counts the same: the gauge of the ring members and
// the gauges of what this replica owns of each kind read what the takeover
// found. Alone in its ring the replica owns everything; a Lease nobody
// renews puts a second replica in the ring, and it owns a share; the Lease
// gone, everything is its again. The counters add up what the takeovers
// handed over. The metrics are the process's, so the test runs alone.
func TestAShardTakeoverLogsWhatItHandedOverAndTheGaugesSayWhatTheReplicaOwns(t *testing.T) {
	const me, other = "etcd-operator-me", "etcd-operator-other"
	f := newFleet(t, takeoverClusters, 1)
	c := f.client
	leaseNamespace := newNamespace(t, c)
	// Four snapshots, as the backup schedule leaves them: one member answers
	// per cluster, so a member is placed with its cluster.
	const snapshots = 4
	for i := range snapshots {
		name := fmt.Sprintf("snap%d", i)
		if err := c.Create(t.Context(), &etcdv1alpha1.EtcdSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: f.namespace},
			Spec: etcdv1alpha1.EtcdSnapshotSpec{
				Cluster: "c0", Member: "c0-0", Destination: s3Destination("backups", "etcd/"+name+".db")},
		}); err != nil {
			t.Fatalf("creating EtcdSnapshot %s: %v", name, err)
		}
	}
	// The counters are the process's: what earlier tests handed over is
	// left out of what this one reads.
	before := handedOver(t)
	observationsBefore := takeoverObservations(t)
	lone := startReplica(t, f.namespace, sharding.Config{PodName: me, LeaseNamespace: leaseNamespace, LeasePrefix: "shard-"}, f.dial, me)

	everything := map[string]int{"EtcdCluster": takeoverClusters, "EtcdMember": takeoverClusters, "EtcdSnapshot": snapshots}
	if handed := awaitTakeover(t, lone, me); !maps.Equal(handed, everything) {
		t.Errorf("alone in the ring the takeover handed over %v, want %v", handed, everything)
	}
	if members, owned := shardGauges(t); members != 1 || !maps.Equal(owned, everything) {
		t.Errorf("alone in the ring the gauges read %v members and %v owned, want 1 and %v", members, owned, everything)
	}

	// A second replica comes into the ring by its Lease alone: nobody
	// renews it, and it is good for an hour.
	foreign := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: "shard-" + other, Namespace: leaseNamespace,
			Labels: map[string]string{sharding.LeaseLabel: "true"}},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity: ptr.To(other), LeaseDurationSeconds: ptr.To[int32](3600), RenewTime: ptr.To(metav1.NowMicro())},
	}
	if err := c.Create(t.Context(), foreign); err != nil {
		t.Fatalf("creating the Lease of %s: %v", other, err)
	}
	awaitRing(t, lone.shard, me, other)
	share := map[string]int{"EtcdCluster": len(f.clustersOf(lone)), "EtcdSnapshot": 0}
	share["EtcdMember"] = share["EtcdCluster"]
	for i := range snapshots {
		if lone.owns(f.namespace, fmt.Sprintf("snap%d", i)) {
			share["EtcdSnapshot"]++
		}
	}
	if share["EtcdCluster"] == 0 || share["EtcdCluster"] == takeoverClusters {
		t.Fatalf("with %s in the ring the replica owns %d of %d clusters: the gauges cannot show a share", other, share["EtcdCluster"], takeoverClusters)
	}
	if handed := awaitTakeover(t, lone, me, other); !maps.Equal(handed, share) {
		t.Errorf("with %s in the ring the takeover handed over %v, want %v", other, handed, share)
	}
	if members, owned := shardGauges(t); members != 2 || !maps.Equal(owned, share) {
		t.Errorf("with %s in the ring the gauges read %v members and %v owned, want 2 and %v", other, members, owned, share)
	}

	// The Lease is gone: the ring loses the replica at once, and everything
	// is the replica's again.
	if err := c.Delete(t.Context(), foreign); err != nil {
		t.Fatalf("deleting the Lease of %s: %v", other, err)
	}
	awaitRing(t, lone.shard, me)
	if handed := awaitTakeover(t, lone, me); !maps.Equal(handed, everything) {
		t.Errorf("back to one replica the takeover handed over %v, want %v", handed, everything)
	}
	if members, owned := shardGauges(t); members != 1 || !maps.Equal(owned, everything) {
		t.Errorf("back to one replica the gauges read %v members and %v owned, want 1 and %v", members, owned, everything)
	}
	for _, kind := range takeoverKinds {
		if handed := handedOver(t)[kind] - before[kind]; handed != float64(2*everything[kind]+share[kind]) {
			t.Errorf("the takeovers handed over %v %ss in all, want %v", handed, kind, 2*everything[kind]+share[kind])
		}
	}
	if got := takeoverObservations(t) - observationsBefore; got < 3 {
		t.Errorf("the three takeovers should each be timed, the histogram holds %d observations", got)
	}
}

// takeoverObservations reads how many times the takeover duration was
// observed off the registry of the process.
func takeoverObservations(t *testing.T) uint64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gathering the registry: %v", err)
	}
	for _, family := range families {
		if family.GetName() != "etcd_operator_shard_takeover_duration_seconds" {
			continue
		}
		var count uint64
		for _, metric := range family.GetMetric() {
			count += metric.GetHistogram().GetSampleCount()
		}
		return count
	}
	return 0
}

// takeoverKinds are the kinds the takeover hands over, as its metric label
// names them.
var takeoverKinds = []string{"EtcdCluster", "EtcdMember", "EtcdSnapshot"}

// awaitTakeover waits until the last takeover the replica logged is one of
// the ring of members, and returns what it says it handed over, by kind.
func awaitTakeover(t *testing.T, r *replica, members ...string) map[string]int {
	t.Helper()
	var last takeoverLine
	if err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, barrierTimeout, true,
		func(context.Context) (bool, error) {
			var ok bool
			if last, ok = lastTakeover(r); !ok || !slices.Equal(last.members, members) {
				return false, nil
			}
			return true, nil
		}); err != nil {
		lines := r.logs.FilterMessage("the shard takeover").All()
		t.Fatalf("%s logged %d takeovers, none last of the ring %v: %v", r.pod, len(lines), members, err)
	}
	return last.handed
}

// takeoverLine is what the log line of one shard takeover says: the members
// of the ring, and what the takeover handed over, by kind.
type takeoverLine struct {
	members []string
	handed  map[string]int
}

// lastTakeover returns the last takeover the replica logged, and false when
// it logged none.
func lastTakeover(r *replica) (takeoverLine, bool) {
	lines := r.logs.FilterMessage("the shard takeover").All()
	if len(lines) == 0 {
		return takeoverLine{}, false
	}
	encoded := zapcore.NewMapObjectEncoder()
	for _, field := range lines[len(lines)-1].Context {
		field.AddTo(encoded)
	}
	line := takeoverLine{handed: map[string]int{}}
	for _, member := range encoded.Fields["members"].([]any) {
		line.members = append(line.members, member.(string))
	}
	for _, kind := range takeoverKinds {
		count, _ := strconv.Atoi(fmt.Sprint(encoded.Fields[strings.ToLower(kind)+"s"]))
		line.handed[kind] = count
	}
	return line, true
}

// shardGauges reads the gauges of the sharding off the registry of the
// process: how many members the ring holds, and what this replica owns of
// each kind, by kind. Both count objects, so both read whole.
func shardGauges(t *testing.T) (members int, owned map[string]int) {
	t.Helper()
	owned = map[string]int{}
	for name, byKind := range readShardMetrics(t) {
		switch name {
		case "etcd_operator_shard_ring_members":
			for _, value := range byKind {
				members = int(value)
			}
		case "etcd_operator_shard_owned_objects":
			for kind, value := range byKind {
				owned[kind] = int(value)
			}
		}
	}
	return members, owned
}

// handedOver reads the counter of what the shard takeovers of the process
// handed over, by kind.
func handedOver(t *testing.T) map[string]float64 {
	t.Helper()
	return readShardMetrics(t)["etcd_operator_shard_takeover_objects_total"]
}

// readShardMetrics reads the sharding metrics of the process off the
// registry of the manager, by name and label.
func readShardMetrics(t *testing.T) map[string]map[string]float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gathering the registry: %v", err)
	}
	read := map[string]map[string]float64{}
	for _, family := range families {
		name := family.GetName()
		if name != "etcd_operator_shard_ring_members" && name != "etcd_operator_shard_owned_objects" &&
			name != "etcd_operator_shard_takeover_objects_total" {
			continue
		}
		byKind := map[string]float64{}
		for _, metric := range family.GetMetric() {
			kind := ""
			for _, label := range metric.GetLabel() {
				kind = label.GetValue()
			}
			byKind[kind] += metric.GetCounter().GetValue() + metric.GetGauge().GetValue()
		}
		read[name] = byKind
	}
	return read
}

// A replica that starts over objects that are there already is handed them
// by its first ring. The events of the initial lists of its controllers come
// before the ring was computed, and are dropped as every event is until
// then; the Lease of the replica is written late here, so that the ring is
// computed after them. A cluster with an alarm in its etcd, a member a user
// created by hand that has no Pod yet and a snapshot that has no Job yet
// are each passed over by their controller once the ring exists.
func TestAReplicaStartsOverTheObjectsThatWereThereBeforeItsRing(t *testing.T) {
	f := newFleet(t, 3, 1)
	c := f.client
	leaseNamespace := newNamespace(t, c)
	armAlarm(t, f.byName["c0"].protocol, "NOSPACE")
	manual := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{
		Name: "c1-join", Namespace: f.namespace, Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: "c1"}}}
	f.create(manual)
	snapshot := &etcdv1alpha1.EtcdSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap0", Namespace: f.namespace},
		Spec: etcdv1alpha1.EtcdSnapshotSpec{
			Cluster: "c2", Member: "c2-0", Destination: s3Destination("backups", "etcd/snap0.db")},
	}
	f.create(snapshot)
	// cert-manager, for the certificates of the member a user created: the
	// storm's stand-in issues them and nothing else is asked of it.
	runWorld(t, newStorm(t, c, f.namespace, 0, 0))

	lone := startReplicaOn(t, delayingLeaseWrites(controlPlane(t), 5*time.Second), f.namespace,
		sharding.Config{PodName: "etcd-operator-lone", LeaseNamespace: leaseNamespace, LeasePrefix: "shard-"},
		f.dial, nil, "etcd-operator-lone")
	awaitDisarmed(t, f.byName["c0"].protocol)
	awaitObject(t, c, &corev1.Pod{}, f.namespace, manual.Name)
	awaitObject(t, c, &batchv1.Job{}, f.namespace, snapshot.Name)
	if lone.dialled("c0") == 0 {
		t.Errorf("%s owns EtcdCluster c0 and never dialed it", lone.pod)
	}
}

// delayingLeaseWrites returns cfg with every write of a Lease held back by
// delay: a replica computes its ring once its Lease is written, and so after
// the initial lists of its controllers, whose events are dropped until then.
func delayingLeaseWrites(cfg *rest.Config, delay time.Duration) *rest.Config {
	cfg = rest.CopyConfig(cfg)
	inner := cfg.WrapTransport
	cfg.WrapTransport = transport.WrapperFunc(func(rt http.RoundTripper) http.RoundTripper {
		if inner != nil {
			rt = inner(rt)
		}
		return roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Method != http.MethodGet && strings.Contains(r.URL.Path, "/leases") {
				select {
				case <-time.After(delay):
				case <-r.Context().Done():
				}
			}
			return rt.RoundTrip(r)
		})
	})
	return cfg
}

// deafToAlarms is the dial of a replica that sees no alarm of a cluster,
// everything else of the protocol being the cluster's: it stands for alarms
// that go up while the replica that owns the cluster is on its way out.
func deafToAlarms(dial DialFunc) DialFunc {
	return func(ctx context.Context, endpoints []string, identity Identity) (Protocol, error) {
		protocol, err := dial(ctx, endpoints, identity)
		if err != nil {
			return nil, err
		}
		return deafToAlarmsProtocol{Protocol: protocol}, nil
	}
}

// deafToAlarmsProtocol is a protocol that reports no alarm.
type deafToAlarmsProtocol struct {
	Protocol
}

// Alarms answers that the cluster has none.
func (p deafToAlarmsProtocol) Alarms(context.Context) ([]Alarm, error) {
	return nil, nil
}

// armAlarm raises an alarm of the type on the first member the protocol
// lists, a cluster with a revision to compact to: what etcd does, with no
// event in Kubernetes.
func armAlarm(t *testing.T, protocol *fakeProtocol, alarm string) {
	t.Helper()
	protocol.mu.Lock()
	defer protocol.mu.Unlock()
	if len(protocol.members) == 0 {
		t.Fatalf("the protocol lists no member to raise a %s alarm on", alarm)
	}
	protocol.alarms = append(protocol.alarms, Alarm{Type: alarm, MemberID: protocol.members[0].ID})
	protocol.revision = 42
}

// alarmsOf returns the alarms the protocol holds.
func alarmsOf(protocol *fakeProtocol) []Alarm {
	protocol.mu.Lock()
	defer protocol.mu.Unlock()
	return slices.Clone(protocol.alarms)
}

// awaitDisarmed waits until the protocol holds no alarm, and fails with the
// alarms it still holds.
func awaitDisarmed(t *testing.T, protocol *fakeProtocol) {
	t.Helper()
	if err := wait.PollUntilContextTimeout(t.Context(), 50*time.Millisecond, 2*time.Minute, true,
		func(context.Context) (bool, error) { return len(alarmsOf(protocol)) == 0, nil }); err != nil {
		t.Fatalf("the alarms %v were never remediated", alarmsOf(protocol))
	}
}

// runnablesOf is the manager the controllers of a replica are registered on,
// remembering every Runnable registered on it: SetupWithManager sets the
// sharding up and keeps its handle to itself.
type runnablesOf struct {
	ctrl.Manager
	runnables []manager.Runnable
}

func (m *runnablesOf) Add(runnable manager.Runnable) error {
	m.runnables = append(m.runnables, runnable)
	return m.Manager.Add(runnable)
}

// handle returns the Sharding registered on the manager.
func (m *runnablesOf) handle(t *testing.T) *sharding.Sharding {
	t.Helper()
	for _, runnable := range m.runnables {
		if shard, ok := runnable.(*sharding.Sharding); ok {
			return shard
		}
	}
	t.Fatal("SetupWithManager registered no sharding on the manager")
	return nil
}

// replica is one replica of a sharded operator in a test: its manager, with
// the three controllers registered through SetupWithManager under its pod
// name, the ring it computes, and what its passes left behind.
type replica struct {
	pod     string
	options Options
	shard   *sharding.Sharding
	dials   *clusterDials
	events  *replicaRecorder
	writes  *objectWrites
	// logs holds what the runnables of its manager logged, for a test that
	// reads a line of it back.
	logs *observer.ObservedLogs
	// stop ends the replica gracefully and returns what its manager ended
	// with; the test ends the replica so when it did not.
	stop func() error
}

// startReplica runs one replica of a sharded operator until the test ends: a
// manager over namespace with the three controllers registered through
// SetupWithManager, set up as the replica of cfg and dialing etcd through
// dial. It returns once the ring of the replica holds exactly the members
// named, when any is.
func startReplica(t *testing.T, namespace string, cfg sharding.Config, dial DialFunc, members ...string) *replica {
	t.Helper()
	return startReplicaOn(t, controlPlane(t), namespace, cfg, dial, nil, members...)
}

// startReplicaWith runs one replica as startReplica does, with tune changing
// the Options of its controllers before they are registered, when given.
func startReplicaWith(t *testing.T, namespace string, cfg sharding.Config, dial DialFunc, tune func(*Options),
	members ...string) *replica {
	t.Helper()
	return startReplicaOn(t, controlPlane(t), namespace, cfg, dial, tune, members...)
}

// startReplicaOn runs one replica as startReplicaWith does, its manager
// talking to the API server through cfg.
func startReplicaOn(t *testing.T, cfg *rest.Config, namespace string, shard sharding.Config, dial DialFunc,
	tune func(*Options), members ...string) *replica {
	t.Helper()
	r := &replica{pod: shard.PodName, dials: &clusterDials{inner: dial}, events: newReplicaRecorder(t.Context()), writes: &objectWrites{}}
	ctx, cancel := context.WithCancel(t.Context())
	// What the runnables of the replica's manager log goes to stderr as
	// before and to the observer: they log through the context the manager
	// starts them with, which carries what the context here does.
	observed, logs := observer.New(zapcore.InfoLevel)
	r.logs = logs
	ctx = logf.IntoContext(ctx, zap.New(zap.WriteTo(os.Stderr), zap.UseDevMode(true),
		zap.RawZapOpts(zaplog.WrapCore(func(core zapcore.Core) zapcore.Core { return zapcore.NewTee(core, observed) }))))
	_, done := startManagerUntil(t, ctx, cfg, fleetCacheOptions(t, namespace), func(mgr ctrl.Manager) error {
		registered := &runnablesOf{Manager: mgr}
		r.options = Options{
			Client: r.writes.client(mgr.GetClient()), Scheme: etcdScheme, Recorder: r.events, Dial: r.dials.dial,
			SnapshotAgentImage: testSnapshotAgentImage, Sharding: &shard,
		}
		if tune != nil {
			tune(&r.options)
		}
		if err := SetupWithManager(registered, r.options); err != nil {
			return err
		}
		// What the controllers of the manager run with, for the passes a
		// test calls by hand: the handle included, and what SetupWithManager
		// takes from the manager.
		r.shard = registered.handle(t)
		r.options.Sharding, r.options.shard = nil, r.shard
		r.options.PKI, r.options.APIReader = r.options.Client, mgr.GetAPIReader()
		return nil
	})
	var once sync.Once
	var stopped error
	r.stop = func() error {
		once.Do(func() {
			cancel()
			stopped = <-done
		})
		return stopped
	}
	t.Cleanup(func() {
		if err := r.stop(); err != nil {
			t.Errorf("stopping the manager of %s: %v", r.pod, err)
		}
	})
	awaitRing(t, r.shard, members...)
	return r
}

// settledEverySecond is the tune of a replica whose settled clusters come
// back every second: a requeue the ring makes stale is refused within one,
// and a window of a few seconds holds passes of every cluster.
func settledEverySecond(o *Options) {
	o.SettledRequeue = time.Second
}

// startLonelyReplica runs one replica of a sharded operator over namespace,
// the other replica of its ring being a Lease nobody renews behind (good
// for an hour), and returns once the ring holds both.
func startLonelyReplica(t *testing.T, namespace string, dial DialFunc) *replica {
	t.Helper()
	leaseNamespace := newNamespace(t, newClient(t, nil))
	other := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: "shard-etcd-operator-other", Namespace: leaseNamespace,
			Labels: map[string]string{sharding.LeaseLabel: "true"}},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity: ptr.To("etcd-operator-other"), LeaseDurationSeconds: ptr.To[int32](3600), RenewTime: ptr.To(metav1.NowMicro())},
	}
	if err := newClient(t, nil).Create(t.Context(), other); err != nil {
		t.Fatalf("creating the Lease of the other replica: %v", err)
	}
	return startReplica(t, namespace, sharding.Config{PodName: "etcd-operator-me", LeaseNamespace: leaseNamespace, LeasePrefix: "shard-"},
		dial, "etcd-operator-me", "etcd-operator-other")
}

// owns reports whether the replica owns the shard of the object called name
// in namespace, an object placed under its own name.
func (r *replica) owns(namespace, name string) bool {
	return r.shard.Owns(sharding.RequestKey(ctrl.Request{NamespacedName: client.ObjectKey{Namespace: namespace, Name: name}}))
}

// ownsIn returns whether the replica owns the shard of the object called name in
// namespace, an object placed under its own name.
func (r *replica) ownsIn(namespace string) func(string) bool {
	return func(name string) bool { return r.owns(namespace, name) }
}

// clusterNames returns the EtcdClusters of the fleet, by name.
func (f *fleet) clusterNames() []string {
	return slices.Sorted(maps.Keys(f.byName))
}

// clustersOf returns the EtcdClusters of the fleet whose shard the replica
// owns, by name; it fails when there is none.
func (f *fleet) clustersOf(r *replica) []string {
	f.t.Helper()
	var names []string
	for name := range f.byName {
		if r.owns(f.namespace, name) {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		f.t.Fatalf("no EtcdCluster of the fleet is %s's", r.pod)
	}
	slices.Sort(names)
	return names
}

// ownersOf returns, by name, the owner among replicas of each object called
// name in namespace, placed under its own name.
func ownersOf(t *testing.T, replicas []*replica, namespace string, names []string) map[string]*replica {
	t.Helper()
	owners := map[string]*replica{}
	for _, name := range names {
		owners[name] = ownerOf(t, replicas, namespace, name)
	}
	return owners
}

// ownedBy returns, by name, the objects of owners whose owner is r.
func ownedBy(owners map[string]*replica, r *replica) []string {
	var names []string
	for name, owner := range owners {
		if owner == r {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// ownerOf returns the one replica among replicas whose shard holds the
// object called name in namespace, placed under its own name, and fails
// unless there is exactly one.
func ownerOf(t *testing.T, replicas []*replica, namespace, name string) *replica {
	t.Helper()
	var owner *replica
	for _, r := range replicas {
		if !r.owns(namespace, name) {
			continue
		}
		if owner != nil {
			t.Fatalf("%s is owned by %s and %s both", name, owner.pod, r.pod)
		}
		owner = r
	}
	if owner == nil {
		t.Fatalf("no replica owns %s", name)
	}
	return owner
}

// dialsOf returns how many times each replica dialed the protocol of each
// cluster.
func dialsOf(replicas []*replica, clusters []string) map[*replica]map[string]int {
	counts := map[*replica]map[string]int{}
	for _, r := range replicas {
		counts[r] = map[string]int{}
		for _, cluster := range clusters {
			counts[r][cluster] = r.dialled(cluster)
		}
	}
	return counts
}

// awaitDials waits until the replica dialed the protocol of each cluster.
func awaitDials(t *testing.T, r *replica, clusters ...string) {
	t.Helper()
	awaitDialsBeyond(t, r, nil, 1, clusters...)
}

// awaitDialsBeyond waits until the replica dialed the protocol of each
// cluster by times more than past says of it: a settled pass of a replica
// that comes back every second is one a second.
func awaitDialsBeyond(t *testing.T, r *replica, past map[string]int, by int, clusters ...string) {
	t.Helper()
	if err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, time.Duration(by+2)*barrierTimeout, true,
		func(context.Context) (bool, error) {
			for _, cluster := range clusters {
				if r.dialled(cluster) < past[cluster]+by {
					return false, nil
				}
			}
			return true, nil
		}); err != nil {
		t.Fatalf("%s did not come to dial %v %d times past %v", r.pod, clusters, by, past)
	}
}

// dialled returns how many times the replica dialed the protocol of the
// cluster: only a pass of the cluster controller dials.
func (r *replica) dialled(cluster string) int { return r.dials.count(cluster) }

// eventsAbout returns how many events the replica recorded about the object
// called name and the objects named after it.
func (r *replica) eventsAbout(name string) int { return r.events.count(name) }

// wroteAbout returns how many writes the replica made to the object called
// name and to the objects named after it.
func (r *replica) wroteAbout(name string) int { return r.writes.count(name) }

// awaitRing waits until the sharding of a replica computed its ring and it
// holds exactly the members named.
func awaitRing(t *testing.T, shard *sharding.Sharding, members ...string) {
	t.Helper()
	if len(members) == 0 {
		return
	}
	if err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, barrierTimeout, true,
		func(context.Context) (bool, error) {
			return shard.Ready() && slices.Equal(shard.Members(), members), nil
		}); err != nil {
		t.Fatalf("the ring of a replica holds %v, want %v: %v", shard.Members(), members, err)
	}
}

// about reports whether an object called name is the cluster's: the cluster
// itself, or one of its objects, which are named after it.
func about(name, cluster string) bool {
	return name == cluster || strings.HasPrefix(name, cluster+"-")
}

// clusterDials is a DialFunc that counts, by cluster, the dials made through
// it: the cluster is the second label of the host of the endpoint,
// https://<member>.<cluster>.<namespace>.svc.
type clusterDials struct {
	inner  DialFunc
	mu     sync.Mutex
	counts map[string]int
}

func (d *clusterDials) dial(ctx context.Context, endpoints []string, identity Identity) (Protocol, error) {
	if len(endpoints) > 0 {
		host, _, _ := strings.Cut(strings.TrimPrefix(endpoints[0], "https://"), ":")
		if labels := strings.Split(host, "."); len(labels) > 1 {
			d.mu.Lock()
			if d.counts == nil {
				d.counts = map[string]int{}
			}
			d.counts[labels[1]]++
			d.mu.Unlock()
		}
	}
	return d.inner(ctx, endpoints, identity)
}

// count returns how many dials were made to the cluster.
func (d *clusterDials) count(cluster string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.counts[cluster]
}

// replicaRecorder is the recorder of one replica: the FakeRecorder that
// keeps its events off the API server, and beside each the object it is
// about, which the FakeRecorder's string does not name. The FakeRecorder
// blocks a pass once its buffer is full, so its events are drained as they
// come, until ctx ends.
type replicaRecorder struct {
	*events.FakeRecorder
	mu      sync.Mutex
	objects []string
}

func newReplicaRecorder(ctx context.Context) *replicaRecorder {
	r := &replicaRecorder{FakeRecorder: events.NewFakeRecorder(1024)}
	go func() {
		for {
			select {
			case <-r.Events:
			case <-ctx.Done():
				return
			}
		}
	}()
	return r
}

// Eventf records the event, and the object it is about.
func (r *replicaRecorder) Eventf(regarding runtime.Object, related runtime.Object,
	eventtype, reason, action, note string, args ...any) {
	r.mu.Lock()
	r.objects = append(r.objects, regarding.(metav1.Object).GetName())
	r.mu.Unlock()
	r.FakeRecorder.Eventf(regarding, related, eventtype, reason, action, note, args...)
}

// count returns how many events were recorded about the object called name
// and the objects named after it.
func (r *replicaRecorder) count(name string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	var n int
	for _, object := range r.objects {
		if about(object, name) {
			n++
		}
	}
	return n
}

// objectWrites counts the writes made through the client wrapped around it,
// by the name of the object written: what the passes of one manager left in
// the API server.
type objectWrites struct {
	mu    sync.Mutex
	names []string
}

// client returns c with every write counted, on the main resource and on
// every subresource.
func (w *objectWrites) client(c client.Client) client.Client {
	return countingClient{Client: c, writes: w}
}

// counted notes a write to obj, whatever came of it: a write the API server
// refused was asked for all the same.
func (w *objectWrites) counted(obj client.Object, err error) error {
	w.mu.Lock()
	w.names = append(w.names, obj.GetName())
	w.mu.Unlock()
	return err
}

// countingClient is the client of a manager that counts its writes.
type countingClient struct {
	client.Client
	writes *objectWrites
}

// Status counts the writes made through the status subresource too.
func (c countingClient) Status() client.SubResourceWriter {
	return countingWriter{SubResourceWriter: c.Client.Status(), writes: c.writes}
}

func (c countingClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	return c.writes.counted(obj, c.Client.Create(ctx, obj, opts...))
}

func (c countingClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	return c.writes.counted(obj, c.Client.Update(ctx, obj, opts...))
}

func (c countingClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	return c.writes.counted(obj, c.Client.Patch(ctx, obj, patch, opts...))
}

func (c countingClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	return c.writes.counted(obj, c.Client.Delete(ctx, obj, opts...))
}

// countingWriter is the writer of a subresource that counts its writes.
type countingWriter struct {
	client.SubResourceWriter
	writes *objectWrites
}

func (w countingWriter) Create(ctx context.Context, obj client.Object, subResource client.Object, opts ...client.SubResourceCreateOption) error {
	return w.writes.counted(obj, w.SubResourceWriter.Create(ctx, obj, subResource, opts...))
}

func (w countingWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	return w.writes.counted(obj, w.SubResourceWriter.Update(ctx, obj, opts...))
}

func (w countingWriter) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	return w.writes.counted(obj, w.SubResourceWriter.Patch(ctx, obj, patch, opts...))
}

// count returns how many writes were made to the object called name and to
// the objects named after it.
func (w *objectWrites) count(name string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	var n int
	for _, object := range w.names {
		if about(object, name) {
			n++
		}
	}
	return n
}

// total returns how many writes were made.
func (w *objectWrites) total() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.names)
}

// splitNames returns, among the objects called <prefix>0, <prefix>1... of
// one namespace, the first want whose shard owns says yes to, and the first
// want it says no to.
func splitNames(t *testing.T, prefix string, owns func(string) bool, want int) (yes, no []string) {
	t.Helper()
	for i := range 10000 {
		name := fmt.Sprintf("%s%d", prefix, i)
		switch {
		case owns(name) && len(yes) < want:
			yes = append(yes, name)
		case !owns(name) && len(no) < want:
			no = append(no, name)
		}
		if len(yes) == want && len(no) == want {
			return yes, no
		}
	}
	t.Fatalf("the names %s<N> do not split %d a side between the shards", prefix, want)
	return nil, nil
}

// runWorld runs the stand-ins of the storm for cert-manager and kubelet
// until the managers of the test have stopped: registered before they
// start, it stops after they did, and a pass still running then still finds
// its world.
func runWorld(t *testing.T, s *storm) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := s.run(ctx); err != nil && ctx.Err() == nil {
			t.Errorf("the stand-ins for cert-manager and kubelet: %v", err)
		}
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

// seeNoPass fails if any of the three controllers starts a pass within.
func seeNoPass(t *testing.T, before reconcileCounts, within time.Duration) {
	t.Helper()
	if err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, within, true,
		func(context.Context) (bool, error) {
			passes := readReconcileCounts(t).since(before)
			return passes["etcdcluster"]+passes["etcdmember"]+passes["etcdsnapshot"] != 0, nil
		}); err == nil {
		t.Errorf("a pass was started over objects the replica does not own: %v", readReconcileCounts(t).since(before))
	}
}

// other returns the one of a and b that is not r.
func (r *replica) other(a, b *replica) *replica {
	if r == a {
		return b
	}
	return a
}

// awaitReady waits until every EtcdCluster of the names is Ready, and fails
// with the status of the first that is not.
func awaitReady(t *testing.T, c client.Client, namespace string, names []string) {
	t.Helper()
	awaitClusters(t, c, namespace, names, -1)
}

// awaitReadyWith waits until the EtcdCluster called name is Ready with
// members members.
func awaitReadyWith(t *testing.T, c client.Client, namespace, name string, members int) {
	t.Helper()
	awaitClusters(t, c, namespace, []string{name}, members)
}

// awaitClusters waits until each EtcdCluster named is Ready — with members
// members, when that is not -1 — and fails with the status of the first that
// is not when they do not.
func awaitClusters(t *testing.T, c client.Client, namespace string, names []string, members int) {
	t.Helper()
	var stuck *etcdv1alpha1.EtcdCluster
	err := wait.PollUntilContextTimeout(t.Context(), 100*time.Millisecond, 3*time.Minute, true,
		func(ctx context.Context) (bool, error) {
			stuck = nil
			for _, name := range names {
				stored := &etcdv1alpha1.EtcdCluster{}
				err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, stored)
				if err != nil {
					return false, client.IgnoreNotFound(err)
				}
				if !isReady(stored) || (members >= 0 && len(stored.Status.Members) != members) {
					stuck = stored
					return false, nil
				}
			}
			return true, nil
		})
	if stuck != nil {
		t.Fatalf("EtcdCluster %s is not Ready with %d members: %+v", stuck.Name, members, stuck.Status)
	}
	if err != nil {
		t.Fatalf("the EtcdClusters %v never came Ready: %v", names, err)
	}
}

// awaitObject waits until the object called name of its kind exists in the
// namespace.
func awaitObject(t *testing.T, c client.Client, object client.Object, namespace, name string) {
	t.Helper()
	if err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, barrierTimeout, true,
		func(ctx context.Context) (bool, error) {
			err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, object)
			return err == nil, client.IgnoreNotFound(err)
		}); err != nil {
		t.Fatalf("the %T %s was never created: %v", object, name, err)
	}
}

// awaitSnapshotPhase waits until the EtcdSnapshot called name reports the
// phase, and fails with its status when it does not.
func awaitSnapshotPhase(t *testing.T, c client.Client, namespace, name string, phase etcdv1alpha1.EtcdSnapshotPhase) {
	t.Helper()
	err := wait.PollUntilContextTimeout(t.Context(), 50*time.Millisecond, 3*time.Minute, true,
		func(ctx context.Context) (bool, error) {
			var snapshot etcdv1alpha1.EtcdSnapshot
			err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &snapshot)
			return err == nil && snapshot.Status.Phase == phase, client.IgnoreNotFound(err)
		})
	if err != nil {
		snapshot := &etcdv1alpha1.EtcdSnapshot{}
		_ = c.Get(t.Context(), client.ObjectKey{Namespace: namespace, Name: name}, snapshot)
		t.Fatalf("EtcdSnapshot %s never reached %s: %+v", name, phase, snapshot.Status)
	}
}

// fetch reads into object the object of its kind called name in namespace.
func fetch(t *testing.T, c client.Client, object client.Object, namespace, name string) {
	t.Helper()
	if err := c.Get(t.Context(), client.ObjectKey{Namespace: namespace, Name: name}, object); err != nil {
		t.Fatalf("reading %T %s: %v", object, name, err)
	}
}

// isReady reports whether the Ready condition of the cluster is True.
func isReady(cluster *etcdv1alpha1.EtcdCluster) bool {
	condition := meta.FindStatusCondition(cluster.Status.Conditions, etcdv1alpha1.ConditionReady)
	return condition != nil && condition.Status == metav1.ConditionTrue
}

// finishJob plays the Job controller and kubelet for the Job called name: a
// Pod from the template of the Job that reports a snapshot result, and the
// Job complete. The Pod carries the labels of the template, as the one the
// Job controller runs does: they are what brings it into the cache of a
// manager.
func finishJob(t *testing.T, c client.Client, namespace, name string) {
	t.Helper()
	ctx := t.Context()
	job := &batchv1.Job{}
	fetch(t, c, job, namespace, name)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name + "-pod", Namespace: namespace, Labels: maps.Clone(job.Spec.Template.Labels)},
		Spec:       *job.Spec.Template.Spec.DeepCopy(),
	}
	pod.Labels["job-name"] = name
	pod.Labels[batchv1.JobNameLabel] = name
	if err := c.Create(ctx, pod); err != nil {
		t.Fatalf("creating the Pod of Job %s: %v", name, err)
	}
	pod.Status = corev1.PodStatus{Phase: corev1.PodSucceeded, ContainerStatuses: []corev1.ContainerStatus{{
		Name:  snapshotContainerName,
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, Message: `{"sizeBytes":123,"revision":7}`}},
	}}}
	if err := c.Status().Update(ctx, pod); err != nil {
		t.Fatalf("reporting the Pod of Job %s succeeded: %v", name, err)
	}
	now := metav1.NewTime(time.Now())
	job.Status.StartTime = ptr.To(metav1.NewTime(now.Add(-time.Minute)))
	job.Status.Succeeded = 1
	job.Status.CompletionTime = &now
	job.Status.Conditions = []batchv1.JobCondition{
		{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue},
		{Type: batchv1.JobComplete, Status: corev1.ConditionTrue},
	}
	if err := c.Status().Update(ctx, job); err != nil {
		t.Fatalf("reporting Job %s complete: %v", name, err)
	}
}

// s3Destination is the S3 destination of a snapshot.
func s3Destination(bucket, key string) etcdv1alpha1.EtcdSnapshotDestination {
	return etcdv1alpha1.EtcdSnapshotDestination{S3: &etcdv1alpha1.EtcdS3Snapshot{
		Bucket: bucket, Key: key, Endpoint: "https://s3.example.com", Region: "us-east-1",
		CredentialsSecret: corev1.LocalObjectReference{Name: "s3-creds"},
	}}
}

// snapshotOf creates the EtcdSnapshot called name, of the first member of
// the cluster called cluster and to S3, labelled the way the backup schedule
// labels its snapshots, and the Job its replica writes for it, named after
// it and owned by it: the events of both, as the replica of the snapshot
// would leave them.
func (f *fleet) snapshotOf(name, cluster string) {
	f.t.Helper()
	snapshot := &etcdv1alpha1.EtcdSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: f.namespace, Labels: map[string]string{
			etcdv1alpha1.EtcdClusterLabel:           cluster,
			etcdv1alpha1.EtcdMemberLabel:            cluster + "-0",
			etcdv1alpha1.EtcdSnapshotScheduledLabel: "true",
		}},
		Spec: etcdv1alpha1.EtcdSnapshotSpec{
			Cluster: cluster, Member: cluster + "-0", Destination: s3Destination("backups", "etcd/"+name+".db")},
	}
	f.create(snapshot)
	stored := &etcdv1alpha1.EtcdSnapshot{}
	f.get(stored, name)
	created := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: f.namespace, Labels: snapshotJobLabels(snapshot)},
		Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{
			Spec: corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever,
				Containers: []corev1.Container{{Name: "snapshot", Image: testSnapshotAgentImage}}}}},
	}
	if err := own(stored, created, etcdScheme); err != nil {
		f.t.Fatalf("owning the Job of EtcdSnapshot %s: %v", name, err)
	}
	f.create(created)
}

// churn changes an object of every kind the three controllers watch of a
// cluster, each the way a pass reads it: the metadata of the EtcdCluster,
// of a member, of its Pod and claim and of the PDB, the data of a Secret,
// the state of a Certificate, and the metadata and the status of the
// snapshot called snapshot and of its Job.
func churn(t *testing.T, f *fleet, fc *fleetCluster, snapshot string) {
	t.Helper()
	ctx := context.Background()
	annotate := func(object client.Object, name string) {
		t.Helper()
		object.SetName(name)
		object.SetNamespace(f.namespace)
		patch := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"example.com/churn":"once"}}}`))
		if err := f.client.Patch(ctx, object, patch); err != nil {
			t.Fatalf("annotating %T %s: %v", object, name, err)
		}
	}
	member := fc.members[0]
	annotate(&etcdv1alpha1.EtcdCluster{}, fc.cluster.Name)
	annotate(&etcdv1alpha1.EtcdMember{}, member.Name)
	annotate(&corev1.Pod{}, member.Name)
	annotate(&corev1.PersistentVolumeClaim{}, dataClaimName(member))
	annotate(&policyv1.PodDisruptionBudget{}, fc.cluster.Name)
	annotate(&etcdv1alpha1.EtcdSnapshot{}, snapshot)
	secret := &corev1.Secret{}
	f.get(secret, fc.cluster.Name+adminSuffix)
	renewed := secret.DeepCopy()
	renewed.Data["tls.crt"] = []byte("renewed")
	if err := f.client.Update(ctx, renewed); err != nil {
		t.Fatalf("renewing Secret %s: %v", secret.Name, err)
	}
	certificate := &certmanagerv1.Certificate{}
	f.get(certificate, fc.cluster.Name+adminSuffix)
	changed := certificate.DeepCopy()
	changed.Status.Conditions = []certmanagerv1.CertificateCondition{{Type: certmanagerv1.CertificateConditionReady,
		Status: cmmeta.ConditionFalse, Reason: "Issuing", Message: "renewing"}}
	if err := f.client.Status().Update(ctx, changed); err != nil {
		t.Fatalf("reporting Certificate %s issuing: %v", certificate.Name, err)
	}
	job := &batchv1.Job{}
	f.get(job, snapshot)
	started := job.DeepCopy()
	started.Status.StartTime = ptr.To(metav1.Now())
	if err := f.client.Status().Update(ctx, started); err != nil {
		t.Fatalf("starting Job %s: %v", job.Name, err)
	}
}
