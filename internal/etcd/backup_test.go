package etcd

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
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

// setSnapshotPhase stores phase in the status of snapshot.
func setSnapshotPhase(t *testing.T, h *harness, snapshot *etcdv1alpha1.EtcdSnapshot,
	phase etcdv1alpha1.EtcdSnapshotPhase) {
	t.Helper()
	stored := h.storedSnapshot(snapshot)
	stored.Status.Phase = phase
	if err := h.client.Status().Update(context.Background(), stored); err != nil {
		t.Fatalf("setting the phase of EtcdSnapshot %s: %v", snapshot.Name, err)
	}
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

// The pass comes back at the closer of two times: its own requeue and the
// next due time. A pass ten seconds before the next backup asks for ten
// seconds when its own requeue is further away, and for its own requeue when
// that is closer. The requeue of a settled pass is the distance to the slot
// of the cluster, so it repeats every settled period: half an hour is sixty
// periods, and a pass half an hour earlier, far from the next due time, has
// the requeue of the pass ten seconds before it.
func TestBackupScheduleRequeuesAtNextDue(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 1)
	cluster = setBackup(t, h, cluster, testBackup(time.Hour, 2))

	h.now = time.Now().UTC()
	h.reconcile(cluster)
	due := latestScheduledCreation(t, h, cluster).Add(time.Hour)

	h.now = due.Add(-10*time.Second - 30*time.Minute)
	own := h.reconcile(h.storedCluster(cluster.Namespace, cluster.Name)).RequeueAfter

	h.now = due.Add(-10 * time.Second)
	result := h.reconcile(h.storedCluster(cluster.Namespace, cluster.Name))
	if len(snapshotsOf(t, h, cluster)) != 1 {
		t.Error("not due yet: no snapshot should be created")
	}
	if want := min(own, 10*time.Second); result.RequeueAfter != want {
		t.Errorf("the pass should requeue for the closer of its own requeue %v and the next due time in %v, want %v got %v",
			own, 10*time.Second, want, result.RequeueAfter)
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
		snapshot := createBackupSnapshot(t, h, cluster, name, "east-0", true, true)
		setSnapshotPhase(t, h, snapshot, etcdv1alpha1.EtcdSnapshotPhaseSucceeded)
		east0 = append(east0, name)
	}
	var east9 []string
	for i := 1; i <= 2; i++ {
		name := fmt.Sprintf("%s-9-%d", cluster.Name, i)
		snapshot := createBackupSnapshot(t, h, cluster, name, "east-9", true, true)
		setSnapshotPhase(t, h, snapshot, etcdv1alpha1.EtcdSnapshotPhaseSucceeded)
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

// Retention only counts Succeeded scheduled snapshots: a Failed one is pruned
// right away, and a snapshot still in flight is neither pruned nor counted.
func TestBackupRetentionPrunesOnlyFinishedSnapshots(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 1)
	cluster = setBackup(t, h, cluster, testBackup(time.Hour, 1))

	// Names order snapshots created in the same second: the higher name is newer.
	succeededOld := createBackupSnapshot(t, h, cluster, "east-0-a-succeeded", "east-0", true, true)
	succeededNew := createBackupSnapshot(t, h, cluster, "east-0-b-succeeded", "east-0", true, true)
	running := createBackupSnapshot(t, h, cluster, "east-0-c-running", "east-0", true, true)
	failed := createBackupSnapshot(t, h, cluster, "east-0-d-failed", "east-0", true, true)
	pending := createBackupSnapshot(t, h, cluster, "east-0-e-pending", "east-0", true, true)
	setSnapshotPhase(t, h, succeededOld, etcdv1alpha1.EtcdSnapshotPhaseSucceeded)
	setSnapshotPhase(t, h, succeededNew, etcdv1alpha1.EtcdSnapshotPhaseSucceeded)
	setSnapshotPhase(t, h, running, etcdv1alpha1.EtcdSnapshotPhaseRunning)
	setSnapshotPhase(t, h, failed, etcdv1alpha1.EtcdSnapshotPhaseFailed)
	setSnapshotPhase(t, h, pending, etcdv1alpha1.EtcdSnapshotPhasePending)

	h.now = latestScheduledCreation(t, h, cluster)
	h.reconcile(h.storedCluster(cluster.Namespace, cluster.Name))

	stored := map[string]etcdv1alpha1.EtcdSnapshot{}
	for _, snapshot := range snapshotsOf(t, h, cluster) {
		stored[snapshot.Name] = snapshot
	}
	for _, name := range []string{succeededOld.Name, failed.Name} {
		snapshot := stored[name]
		if snapshot.Annotations[etcdv1alpha1.EtcdSnapshotPruneAnnotation] != "true" || snapshot.DeletionTimestamp.IsZero() {
			t.Errorf("snapshot %s should be marked for pruning and deleted, got annotations %v deletionTimestamp %v",
				name, snapshot.Annotations, snapshot.DeletionTimestamp)
		}
	}
	for _, name := range []string{succeededNew.Name, running.Name, pending.Name} {
		snapshot := stored[name]
		if snapshot.Annotations[etcdv1alpha1.EtcdSnapshotPruneAnnotation] == "true" || !snapshot.DeletionTimestamp.IsZero() {
			t.Errorf("snapshot %s should be kept, got annotations %v deletionTimestamp %v",
				name, snapshot.Annotations, snapshot.DeletionTimestamp)
		}
	}
}

// A Failed snapshot does not count toward retention, but the newest scheduled
// snapshot of a member stays until a newer tick exists: the schedule derives
// its next due time from it, so pruning it at once would make the member due
// again immediately.
func TestBackupScheduleKeepsTheNewestFailedSnapshotUntilNextTick(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 1)
	cluster = setBackup(t, h, cluster, testBackup(time.Hour, 1))
	h.now = time.Now().UTC()
	h.reconcile(cluster)
	snapshots := snapshotsOf(t, h, cluster)
	if len(snapshots) != 1 {
		t.Fatalf("a due backup should create one snapshot, got %v", snapshotNames(snapshots))
	}
	failed := snapshots[0]
	setSnapshotPhase(t, h, &failed, etcdv1alpha1.EtcdSnapshotPhaseFailed)
	latest := latestScheduledCreation(t, h, cluster)

	h.now = latest.Add(30 * time.Minute)
	h.reconcile(h.storedCluster(cluster.Namespace, cluster.Name))
	remaining := snapshotsOf(t, h, cluster)
	if len(remaining) != 1 || remaining[0].Name != failed.Name {
		t.Fatalf("the newest Failed snapshot should stay until the next tick, got %v", snapshotNames(remaining))
	}
	if remaining[0].Annotations[etcdv1alpha1.EtcdSnapshotPruneAnnotation] == "true" || !remaining[0].DeletionTimestamp.IsZero() {
		t.Errorf("the newest Failed snapshot should not be pruned, got annotations %v deletionTimestamp %v",
			remaining[0].Annotations, remaining[0].DeletionTimestamp)
	}

	h.now = latest.Add(time.Hour)
	h.reconcile(h.storedCluster(cluster.Namespace, cluster.Name))
	after := snapshotsOf(t, h, cluster)
	if len(after) != 1 || after[0].Name == failed.Name {
		t.Fatalf("the next tick should replace the old Failed snapshot with a new one, got %v", snapshotNames(after))
	}
	if after[0].Annotations[etcdv1alpha1.EtcdSnapshotPruneAnnotation] == "true" || !after[0].DeletionTimestamp.IsZero() {
		t.Errorf("the new in-flight snapshot should not be pruned, got annotations %v deletionTimestamp %v",
			after[0].Annotations, after[0].DeletionTimestamp)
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

// A scheduled backup of a cluster too long for the 63-character name limit
// falls back to a short deterministic name: sched-<8 hex of a hash>-<tick>.
// The snapshot then has a valid Job under that name.
func TestBackupScheduleLongClusterName(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster(strings.Repeat("b", 40), 1)
	cluster = setBackup(t, h, cluster, testBackup(time.Hour, 2))

	h.now = time.Now().UTC()
	tick := h.now.Unix()
	h.reconcile(cluster)
	snapshots := snapshotsOf(t, h, cluster)
	if len(snapshots) != 1 {
		t.Fatalf("a due backup should create one scheduled snapshot, got %v", snapshotNames(snapshots))
	}
	snapshot := snapshots[0]
	if len(snapshot.Name) > 63 {
		t.Errorf("a scheduled snapshot name should be at most 63 characters, got %q (%d)", snapshot.Name, len(snapshot.Name))
	}
	pattern := regexp.MustCompile(fmt.Sprintf(`^sched-[0-9a-f]{8}-%d$`, tick))
	if !pattern.MatchString(snapshot.Name) {
		t.Errorf("a long scheduled snapshot name should be sched-<8 hex>-<tick>, got %q", snapshot.Name)
	}

	// The same tick is idempotent.
	h.counter.writes = 0
	h.reconcile(h.storedCluster(cluster.Namespace, cluster.Name))
	if again := snapshotsOf(t, h, cluster); !slices.Equal(snapshotNames(again), snapshotNames(snapshots)) {
		t.Errorf("a repeated pass should not recreate the snapshot: before %v, after %v",
			snapshotNames(snapshots), snapshotNames(again))
	}
	if h.counter.writes != 0 {
		t.Errorf("a repeated pass in the same tick should write nothing, got %d writes", h.counter.writes)
	}

	result := h.reconcileSnapshot(&snapshot)
	if result.RequeueAfter == 0 {
		t.Error("a snapshot whose Job is running should requeue")
	}
	stored := h.storedSnapshot(&snapshot)
	if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseRunning || stored.Status.JobName != snapshot.Name {
		t.Errorf("the long-named scheduled snapshot should run its Job, got %+v", stored.Status)
	}
	job := jobOf(t, h, cluster.Namespace, snapshot.Name)
	owner := metav1.GetControllerOf(job)
	if owner == nil || owner.Kind != "EtcdSnapshot" || owner.Name != snapshot.Name {
		t.Errorf("the Job should be owned by the scheduled snapshot, got %+v", owner)
	}
}

// A failure creating one member's snapshot does not lose the tick for that
// member: every due member is attempted, the others keep their snapshot, and
// the next pass creates only the missing one.
func TestBackupScheduleRetriesFailedMember(t *testing.T) {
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
	cluster = setBackup(t, h, cluster, testBackup(time.Hour, 2))
	h.now = time.Now().UTC()
	tick := h.now.Unix()

	failing := &failSnapshotCreateClient{Client: h.reconciler.Client, member: "east-0", fail: true}
	h.reconciler.Client = failing
	if _, err := h.reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)}); err == nil {
		t.Fatal("a failed snapshot creation should return an error")
	}
	snapshots := snapshotsOf(t, h, cluster)
	wantEast3 := fmt.Sprintf("%s-east-3-%d", cluster.Name, tick)
	if len(snapshots) != 1 || snapshots[0].Name != wantEast3 || snapshots[0].Spec.Member != "east-3" {
		t.Fatalf("the other due member should still get its snapshot, want %q got %v",
			wantEast3, snapshotNames(snapshots))
	}

	failing.fail = false
	h.reconcile(h.storedCluster(cluster.Namespace, cluster.Name))
	snapshots = snapshotsOf(t, h, cluster)
	wantEast0 := fmt.Sprintf("%s-east-0-%d", cluster.Name, tick)
	wantNames := []string{wantEast0, wantEast3}
	slices.Sort(wantNames)
	if !slices.Equal(snapshotNames(snapshots), wantNames) {
		t.Errorf("the next pass should create only the failed member's snapshot, want %v got %v",
			wantNames, snapshotNames(snapshots))
	}
}

// Due is per member: an old scheduled snapshot of one member is due while
// another member's newer snapshot is not, and the pass comes back at the
// earliest member's next due time.
func TestBackupScheduleIsDuePerMember(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 1)
	manual := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: "east-3", Namespace: cluster.Namespace,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name}},
		Spec: etcdv1alpha1.EtcdMemberSpec{PodTemplate: mustTemplate(t, cluster)},
	}
	if err := h.client.Create(context.Background(), manual); err != nil {
		t.Fatalf("creating the manual EtcdMember: %v", err)
	}
	cluster, _ = h.settleMembers(cluster, 2)
	cluster = setBackup(t, h, cluster, testBackup(time.Hour, 2))
	base := time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)
	east0Old := cluster.Name + "-east-0-old"
	east3Old := cluster.Name + "-east-3-old"
	createBackupSnapshot(t, h, cluster, east0Old, "east-0", true, false)
	createBackupSnapshot(t, h, cluster, east3Old, "east-3", true, false)
	h.reconciler.Client = &snapshotTimesClient{Client: h.reconciler.Client, times: map[string]time.Time{
		east0Old: base,
		east3Old: base.Add(30 * time.Minute),
	}}

	// At base+1h the east-0 snapshot is due; the east-3 one is not until
	// base+1h30m.
	h.now = base.Add(time.Hour + time.Second)
	tick := h.now.Unix()
	h.reconcile(h.storedCluster(cluster.Namespace, cluster.Name))
	snapshots := snapshotsOf(t, h, cluster)
	wantEast0New := fmt.Sprintf("%s-east-0-%d", cluster.Name, tick)
	wantEast3New := fmt.Sprintf("%s-east-3-%d", cluster.Name, tick)
	names := snapshotNames(snapshots)
	if !slices.Contains(names, wantEast0New) {
		t.Errorf("the due member east-0 should get a new snapshot %q, got %v", wantEast0New, names)
	}
	if slices.Contains(names, wantEast3New) {
		t.Errorf("the member east-3 is not due yet and should get no snapshot, got %v", names)
	}
}

// The pass comes back at the earliest member's next due time, not the one of
// the newest snapshot of the cluster.
func TestBackupScheduleRequeuesAtEarliestMemberDue(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 1)
	manual := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: "east-3", Namespace: cluster.Namespace,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name}},
		Spec: etcdv1alpha1.EtcdMemberSpec{PodTemplate: mustTemplate(t, cluster)},
	}
	if err := h.client.Create(context.Background(), manual); err != nil {
		t.Fatalf("creating the manual EtcdMember: %v", err)
	}
	cluster, _ = h.settleMembers(cluster, 2)
	cluster = setBackup(t, h, cluster, testBackup(time.Hour, 2))
	base := time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)
	east0Old := cluster.Name + "-east-0-old"
	east3Old := cluster.Name + "-east-3-old"
	createBackupSnapshot(t, h, cluster, east0Old, "east-0", true, false)
	createBackupSnapshot(t, h, cluster, east3Old, "east-3", true, false)
	h.reconciler.Client = &snapshotTimesClient{Client: h.reconciler.Client, times: map[string]time.Time{
		east0Old: base,
		east3Old: base.Add(20 * time.Minute),
	}}

	// Ten seconds before east-0's next due time the pass asks for ten seconds
	// and not for the later due time of east-3, unless its own requeue is
	// closer: the requeue of a settled pass repeats every settled period, so a
	// pass half an hour earlier, far from both due times, has that requeue.
	h.now = base.Add(time.Hour - 10*time.Second - 30*time.Minute)
	own := h.reconcile(h.storedCluster(cluster.Namespace, cluster.Name)).RequeueAfter
	h.now = base.Add(time.Hour - 10*time.Second)
	result := h.reconcile(h.storedCluster(cluster.Namespace, cluster.Name))
	if got := len(snapshotsOf(t, h, cluster)); got != 2 {
		t.Errorf("no snapshot should be due yet, got %d", got)
	}
	if want := min(own, 10*time.Second); result.RequeueAfter != want {
		t.Errorf("the pass should requeue for the closer of its own requeue %v and the earliest member's next due time in %v, want %v got %v",
			own, 10*time.Second, want, result.RequeueAfter)
	}
}

// The snapshots of another EtcdCluster in the namespace are not listed for
// this one, even when they name one of its members: the pass asks for
// spec.cluster alone. They do not hold the schedule back, and retention
// neither counts them nor prunes them.
func TestBackupScheduleIgnoresTheSnapshotsOfAnotherCluster(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 1)
	manual := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: "east-3", Namespace: cluster.Namespace,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name}},
		Spec: etcdv1alpha1.EtcdMemberSpec{PodTemplate: mustTemplate(t, cluster)},
	}
	if err := h.client.Create(context.Background(), manual); err != nil {
		t.Fatalf("creating the manual EtcdMember: %v", err)
	}
	cluster, _ = h.settleMembers(cluster, 2)
	cluster = setBackup(t, h, cluster, testBackup(time.Hour, 1))
	other := &etcdv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{Name: "west", Namespace: cluster.Namespace}}

	// Created in name order, so they are ordered that way when they share a
	// second: c-west-done is the newest succeeded snapshot of east-0, and
	// d-west-running the newest scheduled snapshot of east-3.
	pruned := createBackupSnapshot(t, h, cluster, "a-east-pruned", "east-0", true, false)
	kept := createBackupSnapshot(t, h, cluster, "b-east-kept", "east-0", true, false)
	foreignDone := createBackupSnapshot(t, h, other, "c-west-done", "east-0", true, false)
	foreignRunning := createBackupSnapshot(t, h, other, "d-west-running", "east-3", true, false)
	for _, snapshot := range []*etcdv1alpha1.EtcdSnapshot{pruned, kept, foreignDone} {
		setSnapshotPhase(t, h, snapshot, etcdv1alpha1.EtcdSnapshotPhaseSucceeded)
	}

	// east-3 has no snapshot of its own, so it is due at once although the
	// snapshot of west naming it is less than an hour old; retention keeps
	// one snapshot of east-0, and the one it keeps is its own.
	h.now = time.Now().UTC()
	tick := h.now.Unix()
	h.reconcile(h.storedCluster(cluster.Namespace, cluster.Name))
	want := []string{kept.Name, scheduledSnapshotName(cluster.Name, "east-3", tick)}
	slices.Sort(want)
	if got := snapshotNames(snapshotsOf(t, h, cluster)); !slices.Equal(got, want) {
		t.Errorf("the snapshots of west should neither hold the schedule back nor count toward retention, want %v got %v",
			want, got)
	}
	for _, snapshot := range []*etcdv1alpha1.EtcdSnapshot{foreignDone, foreignRunning} {
		stored := h.storedSnapshot(snapshot)
		if !stored.DeletionTimestamp.IsZero() || stored.Annotations[etcdv1alpha1.EtcdSnapshotPruneAnnotation] == "true" {
			t.Errorf("EtcdSnapshot %s of west should never be pruned by east, got deletionTimestamp %v annotations %v",
				stored.Name, stored.DeletionTimestamp, stored.Annotations)
		}
	}
}

// failSnapshotCreateClient makes Create of an EtcdSnapshot of one member fail
// while fail is true.
type failSnapshotCreateClient struct {
	client.Client
	member string
	fail   bool
}

func (c *failSnapshotCreateClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if c.fail {
		if snapshot, ok := obj.(*etcdv1alpha1.EtcdSnapshot); ok && snapshot.Spec.Member == c.member {
			return fmt.Errorf("injected failure creating EtcdSnapshot %s", snapshot.Name)
		}
	}
	return c.Client.Create(ctx, obj, opts...)
}

// snapshotTimesClient overrides the creation timestamp of the named
// EtcdSnapshots when they are listed, so a test can place two members'
// snapshots apart in time.
type snapshotTimesClient struct {
	client.Client
	times map[string]time.Time
}

func (c *snapshotTimesClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := c.Client.List(ctx, list, opts...); err != nil {
		return err
	}
	if snapshots, ok := list.(*etcdv1alpha1.EtcdSnapshotList); ok {
		for i := range snapshots.Items {
			if ts, ok := c.times[snapshots.Items[i].Name]; ok {
				snapshots.Items[i].CreationTimestamp = metav1.NewTime(ts)
			}
		}
	}
	return nil
}

func snapshotNames(snapshots []etcdv1alpha1.EtcdSnapshot) []string {
	names := make([]string, len(snapshots))
	for i := range snapshots {
		names[i] = snapshots[i].Name
	}
	return names
}
