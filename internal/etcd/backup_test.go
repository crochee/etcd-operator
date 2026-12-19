package etcd

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// testBackup is a backup schedule of the tests: a snapshot every interval,
// kept in a claim of its own per snapshot.
func testBackup(every time.Duration, retention int32) *etcdv1alpha1.EtcdClusterBackupSpec {
	storageClass := "fast"
	return &etcdv1alpha1.EtcdClusterBackupSpec{
		Every:     &metav1.Duration{Duration: every},
		Retention: &retention,
		Destination: &etcdv1alpha1.EtcdSnapshotDestination{
			PVC: &etcdv1alpha1.EtcdSnapshotPVC{
				Size:             resource.MustParse("1Gi"),
				StorageClassName: &storageClass,
			},
		},
	}
}

// setBackup stores cluster with backup as its schedule and returns the stored
// cluster.
func setBackup(t *testing.T, h *harness, cluster *etcdv1alpha1.EtcdCluster,
	backup *etcdv1alpha1.EtcdClusterBackupSpec) *etcdv1alpha1.EtcdCluster {
	t.Helper()
	stored := h.storedCluster(cluster.Namespace, cluster.Name)
	stored.Spec.Backup = backup
	return h.reupdate(stored)
}

// snapshotsOf lists the EtcdSnapshots of the cluster, ordered by name.
func snapshotsOf(t *testing.T, h *harness, cluster *etcdv1alpha1.EtcdCluster) []etcdv1alpha1.EtcdSnapshot {
	t.Helper()
	var list etcdv1alpha1.EtcdSnapshotList
	if err := h.client.List(context.Background(), &list, client.InNamespace(cluster.Namespace)); err != nil {
		t.Fatalf("listing the EtcdSnapshots: %v", err)
	}
	snapshots := make([]etcdv1alpha1.EtcdSnapshot, 0, len(list.Items))
	for i := range list.Items {
		if list.Items[i].Spec.Cluster == cluster.Name {
			snapshots = append(snapshots, list.Items[i])
		}
	}
	slices.SortFunc(snapshots, func(a, b etcdv1alpha1.EtcdSnapshot) int {
		return strings.Compare(a.Name, b.Name)
	})
	return snapshots
}

// createBackupSnapshot creates an EtcdSnapshot of member for the cluster, with
// the scheduled label when scheduled asks for it and the snapshot finalizer
// when finalize asks for it, so that a delete leaves the object in its
// deleting state for the test to inspect.
func createBackupSnapshot(t *testing.T, h *harness, cluster *etcdv1alpha1.EtcdCluster,
	name, member string, scheduled, finalize bool) *etcdv1alpha1.EtcdSnapshot {
	t.Helper()
	labels := map[string]string{
		etcdv1alpha1.EtcdClusterLabel: cluster.Name,
		etcdv1alpha1.EtcdMemberLabel:  member,
	}
	if scheduled {
		labels[etcdv1alpha1.EtcdSnapshotScheduledLabel] = "true"
	}
	snapshot := &etcdv1alpha1.EtcdSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cluster.Namespace, Labels: labels},
		Spec: etcdv1alpha1.EtcdSnapshotSpec{
			Cluster: cluster.Name,
			Member:  member,
			Destination: etcdv1alpha1.EtcdSnapshotDestination{
				PVC: &etcdv1alpha1.EtcdSnapshotPVC{Size: resource.MustParse("1Gi")},
			},
		},
	}
	if finalize {
		snapshot.Finalizers = []string{etcdv1alpha1.EtcdSnapshotFinalizer}
	}
	if err := h.client.Create(context.Background(), snapshot); err != nil {
		t.Fatalf("creating EtcdSnapshot %s: %v", name, err)
	}
	return h.storedSnapshot(snapshot)
}

// latestScheduledCreation returns the creation time of the newest scheduled
// snapshot of the cluster.
func latestScheduledCreation(t *testing.T, h *harness, cluster *etcdv1alpha1.EtcdCluster) time.Time {
	t.Helper()
	var latest time.Time
	for _, snapshot := range snapshotsOf(t, h, cluster) {
		if snapshot.Labels[etcdv1alpha1.EtcdSnapshotScheduledLabel] != "true" {
			continue
		}
		if snapshot.CreationTimestamp.After(latest) {
			latest = snapshot.CreationTimestamp.Time
		}
	}
	if latest.IsZero() {
		t.Fatalf("EtcdCluster %s has no scheduled EtcdSnapshot", cluster.Name)
	}
	return latest
}

// When the schedule of an EtcdCluster is due, the operator takes one
// EtcdSnapshot of every member, the members a user created by hand included,
// named after the tick, labelled as scheduled and owned by the cluster, with
// the destination copied from the backup spec. A second pass in the same tick
// creates nothing.
func TestBackupScheduleCreatesSnapshotsForEveryMember(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, _ := h.readyCluster("east", 1)
	manual := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: "east-3", Namespace: cluster.Namespace,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name}},
		Spec: etcdv1alpha1.EtcdMemberSpec{PodTemplate: mustTemplate(t, cluster)},
	}
	if err := h.client.Create(ctx, manual); err != nil {
		t.Fatalf("creating the manual EtcdMember: %v", err)
	}
	cluster, _ = h.settleMembers(cluster, 2)
	backup := testBackup(time.Hour, 2)
	cluster = setBackup(t, h, cluster, backup)

	h.now = time.Now().UTC()
	tick := h.now.Unix()
	h.reconcile(cluster)

	snapshots := snapshotsOf(t, h, cluster)
	wantNames := []string{
		fmt.Sprintf("%s-east-0-%d", cluster.Name, tick),
		fmt.Sprintf("%s-east-3-%d", cluster.Name, tick),
	}
	if len(snapshots) != len(wantNames) {
		t.Fatalf("due backup should create one EtcdSnapshot per member, want %d got %d: %v",
			len(wantNames), len(snapshots), snapshotNames(snapshots))
	}
	slices.Sort(wantNames)
	for i := range snapshots {
		snapshot := &snapshots[i]
		if snapshot.Name != wantNames[i] {
			t.Errorf("scheduled snapshot name should be <cluster>-<member>-<tick>, want %q got %q", wantNames[i], snapshot.Name)
		}
		if snapshot.Spec.Cluster != cluster.Name {
			t.Errorf("snapshot %s should name cluster %s, got %q", snapshot.Name, cluster.Name, snapshot.Spec.Cluster)
		}
		if snapshot.Labels[etcdv1alpha1.EtcdClusterLabel] != cluster.Name ||
			snapshot.Labels[etcdv1alpha1.EtcdMemberLabel] != snapshot.Spec.Member ||
			snapshot.Labels[etcdv1alpha1.EtcdSnapshotScheduledLabel] != "true" {
			t.Errorf("snapshot %s should carry the cluster, member and scheduled labels, got %v", snapshot.Name, snapshot.Labels)
		}
		if diff := cmp.Diff(backup.Destination, &snapshot.Spec.Destination); diff != "" {
			t.Errorf("snapshot %s should copy the destination of spec.backup, diff (-want +got):\n%s", snapshot.Name, diff)
		}
		owner := metav1.GetControllerOf(snapshot)
		if owner == nil || owner.Kind != "EtcdCluster" || owner.Name != cluster.Name || owner.UID != cluster.UID {
			t.Errorf("snapshot %s should be owned by the EtcdCluster, got %+v", snapshot.Name, owner)
		}
	}

	// A second pass in the same tick writes nothing and creates nothing.
	h.counter.writes = 0
	h.reconcile(h.storedCluster(cluster.Namespace, cluster.Name))
	if again := snapshotsOf(t, h, cluster); !slices.Equal(snapshotNames(again), snapshotNames(snapshots)) {
		t.Errorf("a repeated pass should not recreate the snapshots of the tick: before %v, after %v",
			snapshotNames(snapshots), snapshotNames(again))
	}
	if h.counter.writes != 0 {
		t.Errorf("a repeated pass in the same tick should write nothing, got %d writes", h.counter.writes)
	}
}

// An EtcdSnapshot named after the tick already exists: the operator skips
// it rather than create it again or overwrite it.
func TestBackupScheduleSkipsAnExistingTickSnapshot(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 1)
	cluster = setBackup(t, h, cluster, testBackup(time.Hour, 2))
	h.now = time.Now().UTC()
	name := fmt.Sprintf("%s-east-0-%d", cluster.Name, h.now.Unix())
	existing := createBackupSnapshot(t, h, cluster, name, "east-0", false, false)

	h.counter.writes = 0
	h.reconcile(cluster)

	snapshots := snapshotsOf(t, h, cluster)
	if len(snapshots) != 1 || snapshots[0].Name != name {
		t.Errorf("the existing snapshot of the tick should be left alone, got %v", snapshotNames(snapshots))
	}
	stored := h.storedSnapshot(existing)
	if stored.Labels[etcdv1alpha1.EtcdSnapshotScheduledLabel] == "true" {
		t.Error("the existing snapshot should not be relabelled as scheduled")
	}
	// Once the status caught up with the new spec, a pass that skips the
	// existing tick snapshot writes nothing at all.
	h.counter.writes = 0
	h.reconcile(h.storedCluster(cluster.Namespace, cluster.Name))
	if h.counter.writes != 0 {
		t.Errorf("skipping an existing tick snapshot should write nothing, got %d writes", h.counter.writes)
	}
}

// A backup is due when the newest scheduled snapshot of the cluster is a full
// every old, and immediately when there is none; between the two the
// operator creates nothing.
func TestBackupScheduleIsDueEveryInterval(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 1)
	cluster = setBackup(t, h, cluster, testBackup(time.Hour, 2))

	h.now = time.Now().UTC()
	h.reconcile(cluster)
	first := snapshotsOf(t, h, cluster)
	if len(first) != 1 {
		t.Fatalf("with no scheduled snapshot the backup should be due at once, got %v", snapshotNames(first))
	}
	latest := latestScheduledCreation(t, h, cluster)

	// Halfway to the next due time: nothing to create.
	h.now = latest.Add(30 * time.Minute)
	h.counter.writes = 0
	h.reconcile(h.storedCluster(cluster.Namespace, cluster.Name))
	if got := snapshotsOf(t, h, cluster); !slices.Equal(snapshotNames(got), snapshotNames(first)) {
		t.Errorf("before the next due time no snapshot should be created: before %v, after %v",
			snapshotNames(first), snapshotNames(got))
	}
	if h.counter.writes != 0 {
		t.Errorf("a pass before the next due time should write nothing, got %d writes", h.counter.writes)
	}

	// A full every after the newest scheduled snapshot: due again.
	h.now = latest.Add(time.Hour)
	tick := h.now.Unix()
	h.reconcile(h.storedCluster(cluster.Namespace, cluster.Name))
	second := snapshotsOf(t, h, cluster)
	wantNew := fmt.Sprintf("%s-east-0-%d", cluster.Name, tick)
	if !slices.Contains(snapshotNames(second), wantNew) {
		t.Errorf("the backup should be due at the newest scheduled snapshot plus every, want %q, got %v",
			wantNew, snapshotNames(second))
	}
}

// The pass comes back at the next due time when it is closer than its own
// requeue: a pass ten seconds before the next backup asks for ten seconds.
func TestBackupScheduleRequeuesAtNextDue(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 1)
	cluster = setBackup(t, h, cluster, testBackup(time.Hour, 2))

	h.now = time.Now().UTC()
	h.reconcile(cluster)
	latest := latestScheduledCreation(t, h, cluster)

	h.now = latest.Add(time.Hour).Add(-10 * time.Second)
	result := h.reconcile(h.storedCluster(cluster.Namespace, cluster.Name))
	if len(snapshotsOf(t, h, cluster)) != 1 {
		t.Error("not due yet: no snapshot should be created")
	}
	if result.RequeueAfter != 10*time.Second {
		t.Errorf("the pass should requeue for the next due time, want %v got %v", 10*time.Second, result.RequeueAfter)
	}
}

// Retention keeps the newest scheduled snapshots of each member and marks
// the older ones for pruning before deleting them. A snapshot a user created
// by hand is never pruned, and each member keeps its own retention count.
func TestBackupRetentionPrunesOldestScheduledSnapshotsPerMember(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 1)
	cluster = setBackup(t, h, cluster, testBackup(time.Hour, 2))

	var east0 []string
	for i := 1; i <= 4; i++ {
		name := fmt.Sprintf("%s-0-%d", cluster.Name, i)
		createBackupSnapshot(t, h, cluster, name, "east-0", true, true)
		east0 = append(east0, name)
	}
	var east9 []string
	for i := 1; i <= 2; i++ {
		name := fmt.Sprintf("%s-9-%d", cluster.Name, i)
		createBackupSnapshot(t, h, cluster, name, "east-9", true, true)
		east9 = append(east9, name)
	}
	manualName := cluster.Name + "-manual"
	createBackupSnapshot(t, h, cluster, manualName, "east-0", false, true)

	h.now = latestScheduledCreation(t, h, cluster)
	h.reconcile(h.storedCluster(cluster.Namespace, cluster.Name))

	stored := map[string]etcdv1alpha1.EtcdSnapshot{}
	for _, snapshot := range snapshotsOf(t, h, cluster) {
		stored[snapshot.Name] = snapshot
	}
	for _, name := range east0[:2] {
		snapshot, ok := stored[name]
		if !ok {
			t.Errorf("pruned snapshot %s should stay while its finalizer holds it", name)
			continue
		}
		if snapshot.Annotations[etcdv1alpha1.EtcdSnapshotPruneAnnotation] != "true" {
			t.Errorf("pruned snapshot %s should carry the prune annotation, got %v", name, snapshot.Annotations)
		}
		if snapshot.DeletionTimestamp.IsZero() {
			t.Errorf("pruned snapshot %s should be deleted, got deletionTimestamp %v", name, snapshot.DeletionTimestamp)
		}
	}
	for _, name := range append(east0[2:], manualName) {
		snapshot := stored[name]
		if !snapshot.DeletionTimestamp.IsZero() || snapshot.Annotations[etcdv1alpha1.EtcdSnapshotPruneAnnotation] == "true" {
			t.Errorf("snapshot %s should be kept, got deletionTimestamp %v annotations %v",
				name, snapshot.DeletionTimestamp, snapshot.Annotations)
		}
	}
	for _, name := range east9 {
		snapshot := stored[name]
		if !snapshot.DeletionTimestamp.IsZero() || snapshot.Annotations[etcdv1alpha1.EtcdSnapshotPruneAnnotation] == "true" {
			t.Errorf("snapshot %s of another member should be kept by its own retention, got deletionTimestamp %v annotations %v",
				name, snapshot.DeletionTimestamp, snapshot.Annotations)
		}
	}
}

// A paused cluster creates no scheduled snapshots and prunes none, even when
// the schedule is due and snapshots exceed the retention.
func TestPausedClusterCreatesAndPrunesNoSnapshots(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 1)
	cluster = setBackup(t, h, cluster, testBackup(time.Hour, 1))
	var names []string
	for i := 1; i <= 3; i++ {
		name := fmt.Sprintf("%s-0-%d", cluster.Name, i)
		createBackupSnapshot(t, h, cluster, name, "east-0", true, true)
		names = append(names, name)
	}
	createBackupSnapshot(t, h, cluster, cluster.Name+"-manual", "east-0", false, true)

	latest := latestScheduledCreation(t, h, cluster)
	h.now = latest.Add(time.Hour)
	stored := h.storedCluster(cluster.Namespace, cluster.Name)
	stored.Spec.Paused = true
	cluster = h.reupdate(stored)
	h.reconcile(cluster)

	snapshots := snapshotsOf(t, h, cluster)
	if len(snapshots) != len(names)+1 {
		t.Errorf("a paused cluster should create no snapshot, want %d got %d: %v",
			len(names)+1, len(snapshots), snapshotNames(snapshots))
	}
	for _, snapshot := range snapshots {
		if !snapshot.DeletionTimestamp.IsZero() ||
			snapshot.Annotations[etcdv1alpha1.EtcdSnapshotPruneAnnotation] == "true" {
			t.Errorf("a paused cluster should prune no snapshot, %s has deletionTimestamp %v annotations %v",
				snapshot.Name, snapshot.DeletionTimestamp, snapshot.Annotations)
		}
	}
}

// A deleted cluster creates no scheduled snapshots and prunes none, even when
// the schedule is due and snapshots exceed the retention.
func TestDeletingClusterCreatesAndPrunesNoSnapshots(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, _ := h.readyCluster("east", 1)
	cluster = setBackup(t, h, cluster, testBackup(time.Hour, 1))
	var names []string
	for i := 1; i <= 3; i++ {
		name := fmt.Sprintf("%s-0-%d", cluster.Name, i)
		createBackupSnapshot(t, h, cluster, name, "east-0", true, true)
		names = append(names, name)
	}

	latest := latestScheduledCreation(t, h, cluster)
	h.now = latest.Add(time.Hour)
	if err := h.client.Delete(ctx, h.storedCluster(cluster.Namespace, cluster.Name)); err != nil {
		t.Fatalf("deleting the EtcdCluster: %v", err)
	}
	deleting := h.storedCluster(cluster.Namespace, cluster.Name)
	h.reconcile(deleting)

	snapshots := snapshotsOf(t, h, cluster)
	if len(snapshots) != len(names) {
		t.Errorf("a deleting cluster should create no snapshot, want %d got %d: %v",
			len(names), len(snapshots), snapshotNames(snapshots))
	}
	for _, snapshot := range snapshots {
		if !snapshot.DeletionTimestamp.IsZero() ||
			snapshot.Annotations[etcdv1alpha1.EtcdSnapshotPruneAnnotation] == "true" {
			t.Errorf("a deleting cluster should prune no snapshot, %s has deletionTimestamp %v annotations %v",
				snapshot.Name, snapshot.DeletionTimestamp, snapshot.Annotations)
		}
	}
}

func snapshotNames(snapshots []etcdv1alpha1.EtcdSnapshot) []string {
	names := make([]string, len(snapshots))
	for i := range snapshots {
		names[i] = snapshots[i].Name
	}
	return names
}
