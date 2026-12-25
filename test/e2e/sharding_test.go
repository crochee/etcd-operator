//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	ctrl "sigs.k8s.io/controller-runtime"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The operator as `make e2e` ships it (config/default): two active replicas,
// each known to the others by a Lease it renews. The label and the prefix are
// what the README documents.
const (
	operatorNamespace  = "etcd-operator-system"
	operatorDeployment = "etcd-operator"
	operatorPodLabel   = "app.kubernetes.io/name"
	shardLeaseLabel    = "etcd.crochee.io/shard-member"
	shardLeasePrefix   = "etcd-operator-shard-"
	// watchPeriod is how often the cluster is read while the operator is
	// scaled and rolled.
	watchPeriod = 3 * time.Second
	// backupEvery is the backup interval of the cluster of the test.
	// crashTakeover is how long a replica that died without deleting its
	// Lease stays in the ring — the 30s of its Lease and 5s of grace — which
	// is the longest a shard waits for its next owner.
	backupEvery   = time.Minute
	crashTakeover = 35 * time.Second
)

// identities is what must not change about a set of objects: the UID of
// each, by name.
type identities map[string]types.UID

// The Deployment the operator ships as runs two active replicas: every
// replica keeps a Lease of the shard ring and reconciles the shards the ring
// gives it. Scaling it 2 → 3 → 2 and restarting it roll by roll move clusters
// from one replica to another. All the while a Ready cluster stays Ready with
// the same members and the same member Pods, and what the operator owes it
// goes on: its scheduled backups keep producing snapshots.
func TestAClusterStaysManagedWhileTheOperatorIsScaledAndRolledOnKind(t *testing.T) {
	if os.Getenv("E2E_SKIP") != "" {
		t.Skip("E2E_SKIP is set")
	}
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(etcdv1alpha1.AddToScheme(scheme))
	c, err := client.New(ctrl.GetConfigOrDie(), client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("creating the client: %v", err)
	}
	ctx := context.Background()

	// Two active replicas: each ready, each renewing a Lease of the ring.
	first := waitOperatorReplicas(t, c, 2, 3*time.Minute)

	namespace := "etcd-e2e-active"
	ensureNamespace(t, ctx, c, namespace)
	cluster := &etcdv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "active", Namespace: namespace},
		Spec:       e2eClusterSpec("3.7.0-0", 3),
	}
	// A backup every minute keeps the operator owing the cluster a snapshot
	// of each member for the whole test.
	cluster.Spec.Backup = &etcdv1alpha1.EtcdClusterBackupSpec{
		Every:     &metav1.Duration{Duration: backupEvery},
		Retention: ptr.To(int32(10)),
		Destination: &etcdv1alpha1.EtcdSnapshotDestination{
			PVC: &etcdv1alpha1.EtcdSnapshotPVC{Size: resource.MustParse("1Gi")},
		},
	}
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatalf("creating the EtcdCluster: %v", err)
	}
	// The cluster takes a snapshot of every member each minute: it goes with
	// the test, or the rest of the suite would run under its Jobs.
	t.Cleanup(func() {
		if err := c.Delete(context.Background(), cluster); err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("deleting the EtcdCluster: %v", err)
		}
	})
	waitReady(t, c, cluster, 3, "3.7.0-0", 8*time.Minute)

	// From here on nothing about the cluster may change but its backups:
	// every read the watch finds changed fails the test, however it ends.
	stored := &etcdv1alpha1.EtcdCluster{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), stored); err != nil {
		t.Fatalf("reading the EtcdCluster: %v", err)
	}
	watch := newClusterWatch(t, c, stored)
	defer func() {
		for _, problem := range watch.stop() {
			t.Errorf("while the operator was scaled and rolled, %s", problem)
		}
	}()
	watch.start()

	members := slices.Sorted(maps.Keys(watch.members))
	// The first backups are taken while the cluster is with the replicas it
	// started with.
	waitBackups(t, c, namespace, cluster.Name, members, nil, 6*time.Minute)

	// Scaling 2 → 3 adds a replica and leaves the two that run alone; the
	// clusters it comes to own move to it.
	scaleOperator(t, 3)
	three := waitOperatorReplicas(t, c, 3, 4*time.Minute)
	for name, uid := range first {
		if three[name] != uid {
			t.Errorf("scaling up should leave the replica %s running, got replicas %v", name, three)
		}
	}

	// Scaling 3 → 2 stops a replica, which releases its Lease as it goes:
	// the Leases left are those of the two still running.
	scaleOperator(t, 2)
	two := waitOperatorReplicas(t, c, 2, 4*time.Minute)

	// A rolling restart replaces both replicas one at a time, so every
	// cluster ends up with a replica that never had it.
	rollOperator(t, c)
	rolled := waitOperatorReplicas(t, c, 2, 5*time.Minute)
	for name := range rolled {
		if _, old := two[name]; old {
			t.Errorf("the roll should replace every replica, %s is one of the old", name)
		}
	}
	t.Logf("the roll replaced %s with %s",
		strings.Join(slices.Sorted(maps.Keys(two)), ", "), strings.Join(slices.Sorted(maps.Keys(rolled)), ", "))

	// The backups go on across the handovers. The snapshots there are once
	// the roll is over were scheduled by replicas that are gone; what is
	// waited for now is one more per member, scheduled by a replica that
	// never had the cluster. And over the whole run no member may have gone
	// without a snapshot for longer than one interval and crashTakeover: a
	// handover costs no tick.
	known := map[string]bool{}
	for _, snapshot := range listSnapshots(t, c, namespace, cluster.Name) {
		known[snapshot.Name] = true
	}
	assertNoTickLost(t, waitBackups(t, c, namespace, cluster.Name, members, known, 6*time.Minute), backupEvery+crashTakeover)

	// The cluster is as it was, member for member and Pod for Pod.
	for _, problem := range watch.check(ctx) {
		t.Errorf("after the handovers, %s", problem)
	}
}

// waitOperatorReplicas waits until the operator Deployment runs exactly want
// active replicas, and returns them by Pod name.
func waitOperatorReplicas(t *testing.T, c client.Client, want int32, timeout time.Duration) identities {
	t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(timeout)
	for {
		replicas, problems := operatorRunning(ctx, c, want)
		if len(problems) == 0 {
			return replicas
		}
		if time.Now().After(deadline) {
			t.Fatalf("the operator should run %d active replicas, but %s", want, strings.Join(problems, "; "))
		}
		time.Sleep(2 * time.Second)
	}
}

// operatorRunning returns the replicas of the operator by Pod name and what
// keeps them from being exactly want active replicas: the Deployment not
// settled on want, a replica that is not ready, a replica without a Lease of
// the ring renewed within its duration, or such a Lease left behind.
func operatorRunning(ctx context.Context, c client.Client, want int32) (identities, []string) {
	deployment := &appsv1.Deployment{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: operatorNamespace, Name: operatorDeployment}, deployment); err != nil {
		return nil, []string{fmt.Sprintf("reading the operator Deployment: %v", err)}
	}
	var problems []string
	status := deployment.Status
	if deployment.Spec.Replicas == nil || *deployment.Spec.Replicas != want || status.ObservedGeneration != deployment.Generation ||
		status.Replicas != want || status.UpdatedReplicas != want || status.ReadyReplicas != want || status.AvailableReplicas != want {
		problems = append(problems, fmt.Sprintf("the Deployment runs %d replicas, %d updated, %d ready and %d available of %d wanted, on generation %d of %d",
			status.Replicas, status.UpdatedReplicas, status.ReadyReplicas, status.AvailableReplicas, want, status.ObservedGeneration, deployment.Generation))
	}
	var pods corev1.PodList
	if err := c.List(ctx, &pods, client.InNamespace(operatorNamespace), client.MatchingLabels{operatorPodLabel: operatorDeployment}); err != nil {
		return nil, []string{fmt.Sprintf("listing the operator Pods: %v", err)}
	}
	replicas := identities{}
	for _, pod := range pods.Items {
		if pod.DeletionTimestamp.IsZero() {
			replicas[pod.Name] = pod.UID
		} else {
			problems = append(problems, fmt.Sprintf("the replica %s is still terminating", pod.Name))
		}
	}
	if int32(len(replicas)) != want {
		problems = append(problems, fmt.Sprintf("%d replicas run, want %d", len(replicas), want))
	}
	var leases coordinationv1.LeaseList
	if err := c.List(ctx, &leases, client.InNamespace(operatorNamespace), client.HasLabels{shardLeaseLabel}); err != nil {
		return nil, []string{fmt.Sprintf("listing the Leases of the ring: %v", err)}
	}
	// A replica renews its Lease every 10s under a duration of 30s: one not
	// renewed for a whole duration is about to leave the ring, or did.
	now := time.Now()
	for _, lease := range leases.Items {
		name, ours := strings.CutPrefix(lease.Name, shardLeasePrefix)
		if !ours || replicas[name] == "" {
			problems = append(problems, fmt.Sprintf("the Lease %s belongs to no running replica", lease.Name))
			continue
		}
		if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != name {
			problems = append(problems, fmt.Sprintf("the Lease %s is held by %v, not by the replica %s", lease.Name, lease.Spec.HolderIdentity, name))
		}
		if lease.Spec.RenewTime == nil || lease.Spec.LeaseDurationSeconds == nil ||
			now.Sub(lease.Spec.RenewTime.Time) >= time.Duration(*lease.Spec.LeaseDurationSeconds)*time.Second {
			problems = append(problems, fmt.Sprintf("the Lease %s was last renewed at %v", lease.Name, lease.Spec.RenewTime))
		}
	}
	if len(leases.Items) != len(replicas) {
		problems = append(problems, fmt.Sprintf("%d replicas run for %d Leases of the ring", len(replicas), len(leases.Items)))
	}
	return replicas, problems
}

// scaleOperator scales the operator Deployment to replicas the way kubectl
// scale does, through its scale subresource.
func scaleOperator(t *testing.T, replicas int32) {
	t.Helper()
	clientset, err := kubernetes.NewForConfig(ctrl.GetConfigOrDie())
	if err != nil {
		t.Fatalf("creating the clientset: %v", err)
	}
	deployments := clientset.AppsV1().Deployments(operatorNamespace)
	scale, err := deployments.GetScale(context.Background(), operatorDeployment, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("reading the scale of the operator Deployment: %v", err)
	}
	scale.Spec.Replicas = replicas
	if _, err := deployments.UpdateScale(context.Background(), operatorDeployment, scale, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("scaling the operator Deployment to %d: %v", replicas, err)
	}
}

// rollOperator restarts the operator Deployment the way kubectl rollout
// restart does: an annotation on its Pod template starts a rolling update.
func rollOperator(t *testing.T, c client.Client) {
	t.Helper()
	deployment := &appsv1.Deployment{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: operatorNamespace, Name: operatorDeployment}, deployment); err != nil {
		t.Fatalf("reading the operator Deployment: %v", err)
	}
	if deployment.Spec.Template.Annotations == nil {
		deployment.Spec.Template.Annotations = map[string]string{}
	}
	deployment.Spec.Template.Annotations["kubectl.kubernetes.io/restartedAt"] = time.Now().UTC().Format(time.RFC3339)
	if err := c.Update(context.Background(), deployment); err != nil {
		t.Fatalf("restarting the operator Deployment: %v", err)
	}
}

// waitBackups waits until every member of the cluster has a scheduled
// snapshot that succeeded and is not among known — as none is when known is
// nil — and returns the snapshots of the cluster then.
func waitBackups(t *testing.T, c client.Client, namespace, cluster string, members []string, known map[string]bool,
	timeout time.Duration) []etcdv1alpha1.EtcdSnapshot {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		snapshots := listSnapshots(t, c, namespace, cluster)
		backedUp := map[string]bool{}
		for _, snapshot := range snapshots {
			backedUp[snapshot.Spec.Member] = backedUp[snapshot.Spec.Member] ||
				(snapshot.Status.Phase == etcdv1alpha1.EtcdSnapshotPhaseSucceeded && !known[snapshot.Name])
		}
		var waiting []string
		for _, member := range members {
			if !backedUp[member] {
				waiting = append(waiting, member)
			}
		}
		if len(waiting) == 0 {
			return snapshots
		}
		if time.Now().After(deadline) {
			t.Fatalf("the members %v should each have a new snapshot that succeeded; snapshots %s",
				waiting, describeSnapshots(snapshots))
		}
		time.Sleep(3 * time.Second)
	}
}

// assertNoTickLost fails the test when a member of the cluster went longer
// than gap without a scheduled snapshot: the backup schedule stopped
// keeping up, across a handover of the operator.
func assertNoTickLost(t *testing.T, snapshots []etcdv1alpha1.EtcdSnapshot, gap time.Duration) {
	t.Helper()
	slices.SortFunc(snapshots, func(a, b etcdv1alpha1.EtcdSnapshot) int {
		return a.CreationTimestamp.Compare(b.CreationTimestamp.Time)
	})
	previous := map[string]time.Time{}
	for _, snapshot := range snapshots {
		if last, ok := previous[snapshot.Spec.Member]; ok && snapshot.CreationTimestamp.Sub(last) > gap {
			t.Errorf("the member %s went %s without a scheduled snapshot, from %s to %s: a handover of the operator cost a tick",
				snapshot.Spec.Member, snapshot.CreationTimestamp.Sub(last), last.UTC().Format(time.RFC3339), snapshot.CreationTimestamp.UTC().Format(time.RFC3339))
		}
		previous[snapshot.Spec.Member] = snapshot.CreationTimestamp.Time
	}
}

// listSnapshots lists the snapshots of the cluster, and ends the test on one
// that failed: a failed snapshot is terminal and is never retried.
func listSnapshots(t *testing.T, c client.Client, namespace, cluster string) []etcdv1alpha1.EtcdSnapshot {
	t.Helper()
	var snapshots etcdv1alpha1.EtcdSnapshotList
	if err := c.List(context.Background(), &snapshots, client.InNamespace(namespace), client.MatchingFields{"spec.cluster": cluster}); err != nil {
		t.Fatalf("listing the EtcdSnapshots of %s: %v", cluster, err)
	}
	for _, snapshot := range snapshots.Items {
		if snapshot.Status.Phase == etcdv1alpha1.EtcdSnapshotPhaseFailed {
			t.Fatalf("the EtcdSnapshot %s failed: %s: %s", snapshot.Name, snapshot.Status.Reason, snapshot.Status.Message)
		}
	}
	return snapshots.Items
}

// describeSnapshots names each snapshot with its member and its phase.
func describeSnapshots(snapshots []etcdv1alpha1.EtcdSnapshot) string {
	described := make([]string, 0, len(snapshots))
	for _, snapshot := range snapshots {
		described = append(described, fmt.Sprintf("%s (%s, %s)", snapshot.Name, snapshot.Spec.Member, snapshot.Status.Phase))
	}
	return strings.Join(described, ", ")
}

// clusterWatch reads a Ready cluster over and over while the operator is
// scaled and rolled, and records every read on which the cluster is not as
// it was when the watch started.
type clusterWatch struct {
	client    client.Client
	key       client.ObjectKey
	clusterID string
	// members and pods are the EtcdMembers and the member Pods of the
	// cluster as they were when the watch started.
	members  identities
	pods     identities
	halt     chan struct{}
	done     chan struct{}
	stopped  sync.Once
	mu       sync.Mutex
	problems []string
}

// newClusterWatch returns a watch of the cluster as stored is then.
func newClusterWatch(t *testing.T, c client.Client, stored *etcdv1alpha1.EtcdCluster) *clusterWatch {
	t.Helper()
	w := &clusterWatch{
		client:    c,
		key:       client.ObjectKeyFromObject(stored),
		clusterID: stored.Status.ClusterID,
		halt:      make(chan struct{}),
		done:      make(chan struct{}),
	}
	members, pods, problems := w.read(context.Background())
	if len(problems) > 0 {
		t.Fatalf("reading the members of the cluster: %s", strings.Join(problems, "; "))
	}
	w.members, w.pods = members, pods
	return w
}

// start reads the cluster every watchPeriod until stop is called.
func (w *clusterWatch) start() {
	go func() {
		defer close(w.done)
		ticker := time.NewTicker(watchPeriod)
		defer ticker.Stop()
		for {
			select {
			case <-w.halt:
				return
			case <-ticker.C:
				w.record()
			}
		}
	}()
}

// stop ends the watch and returns every problem it recorded.
func (w *clusterWatch) stop() []string {
	w.stopped.Do(func() { close(w.halt) })
	<-w.done
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.problems)
}

// record reads the cluster once and keeps what differs.
func (w *clusterWatch) record() {
	problems := w.check(context.Background())
	w.mu.Lock()
	defer w.mu.Unlock()
	w.problems = append(w.problems, problems...)
}

// read lists the EtcdMembers and the member Pods of the cluster, the objects
// that carry its label, and returns their identities with what made a list
// fail.
func (w *clusterWatch) read(ctx context.Context) (identities, identities, []string) {
	selector := client.MatchingLabels{etcdv1alpha1.EtcdClusterLabel: w.key.Name}
	var members etcdv1alpha1.EtcdMemberList
	var pods corev1.PodList
	var problems []string
	if err := w.client.List(ctx, &members, client.InNamespace(w.key.Namespace), selector); err != nil {
		problems = append(problems, fmt.Sprintf("listing the EtcdMembers: %v", err))
	}
	if err := w.client.List(ctx, &pods, client.InNamespace(w.key.Namespace), selector); err != nil {
		problems = append(problems, fmt.Sprintf("listing the member Pods: %v", err))
	}
	return memberIdentities(members.Items), podIdentities(pods.Items), problems
}

// check reads the cluster, its members and their Pods once, and returns what
// differs from the cluster as it was when the watch started.
func (w *clusterWatch) check(ctx context.Context) []string {
	stored := &etcdv1alpha1.EtcdCluster{}
	if err := w.client.Get(ctx, w.key, stored); err != nil {
		return []string{fmt.Sprintf("reading the EtcdCluster: %v", err)}
	}
	var problems []string
	ready := false
	for _, condition := range stored.Status.Conditions {
		if condition.Type == etcdv1alpha1.ConditionReady && condition.Status == metav1.ConditionTrue {
			ready = true
		}
	}
	if !ready {
		problems = append(problems, fmt.Sprintf("the cluster was not Ready: conditions %+v", stored.Status.Conditions))
	}
	readyVoters := 0
	for _, member := range stored.Status.Members {
		if member.State == etcdv1alpha1.EtcdMemberVoter && member.Ready {
			readyVoters++
		}
	}
	if len(stored.Status.Members) != len(w.members) || readyVoters != len(w.members) {
		problems = append(problems, fmt.Sprintf("the cluster had %d members of which %d Ready voters, want %d: %+v",
			len(stored.Status.Members), readyVoters, len(w.members), stored.Status.Members))
	}
	if stored.Status.ClusterID != w.clusterID {
		problems = append(problems, fmt.Sprintf("the cluster ID changed from %s to %s", w.clusterID, stored.Status.ClusterID))
	}
	members, pods, read := w.read(ctx)
	if len(read) > 0 {
		return append(problems, read...)
	}
	problems = append(problems, identityProblems(members, w.members, "EtcdMember")...)
	problems = append(problems, identityProblems(pods, w.pods, "member Pod")...)
	return problems
}

// memberIdentities returns the identities of the EtcdMembers.
func memberIdentities(members []etcdv1alpha1.EtcdMember) identities {
	got := make(identities, len(members))
	for _, member := range members {
		got[member.Name] = member.UID
	}
	return got
}

// podIdentities returns the identities of the Pods.
func podIdentities(pods []corev1.Pod) identities {
	got := make(identities, len(pods))
	for _, pod := range pods {
		got[pod.Name] = pod.UID
	}
	return got
}

// identityProblems returns what differs between the identities got and the
// identities want, each named by its kind: an object that is gone, one that
// appeared, and one that was replaced under the same name.
func identityProblems(got, want identities, kind string) []string {
	var problems []string
	for name, uid := range want {
		switch gotUID := got[name]; {
		case gotUID == "":
			problems = append(problems, fmt.Sprintf("the %s %s is gone", kind, name))
		case gotUID != uid:
			problems = append(problems, fmt.Sprintf("the %s %s was replaced, UID %s for %s", kind, name, uid, gotUID))
		}
	}
	for name := range got {
		if want[name] == "" {
			problems = append(problems, fmt.Sprintf("the %s %s appeared", kind, name))
		}
	}
	return problems
}
