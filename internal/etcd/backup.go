package etcd

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// reconcileBackup converges the backup schedule of an unpaused cluster: each
// member is due when its newest scheduled snapshot is a full every old, or
// at once when it has none, and every due member gets one EtcdSnapshot for
// the tick of this pass; then each member's retention is enforced. It returns
// how long until the earliest member's next tick is due, or zero when no
// future tick is known.
func (p *pass) reconcileBackup(ctx context.Context) (time.Duration, error) {
	backup := p.cluster.Spec.Backup
	if backup == nil {
		return 0, nil
	}
	snapshots, err := p.clusterSnapshots(ctx)
	if err != nil {
		return 0, err
	}
	every := backup.Every.Duration
	created, err := p.createDueSnapshots(ctx, snapshots, backup.Destination, every)
	if err != nil {
		return 0, err
	}
	snapshots = append(snapshots, created...)
	if err := p.pruneSnapshots(ctx, snapshots, int(*backup.Retention)); err != nil {
		return 0, err
	}
	return p.nextBackupWait(snapshots, every), nil
}

// createDueSnapshots creates the snapshot of every due member for the tick of
// this pass, skipping the names that already exist, and returns the ones it
// created. A failure for one member does not stop the others; all failures
// are returned together.
func (p *pass) createDueSnapshots(ctx context.Context, snapshots []etcdv1alpha1.EtcdSnapshot,
	destination *etcdv1alpha1.EtcdSnapshotDestination, every time.Duration) ([]etcdv1alpha1.EtcdSnapshot, error) {
	tick := p.now.Unix()
	names := make(map[string]bool, len(snapshots))
	for i := range snapshots {
		names[snapshots[i].Name] = true
	}
	var created []etcdv1alpha1.EtcdSnapshot
	var errs []error
	for _, member := range p.membership.nonTerminating() {
		latest := newestScheduledSnapshotOfMember(snapshots, member.Name)
		if latest != nil && p.now.Before(latest.CreationTimestamp.Add(every)) {
			continue
		}
		name := scheduledSnapshotName(p.cluster.Name, member.Name, tick)
		if names[name] {
			continue
		}
		snapshot, err := p.snapshotFor(member.Name, name, destination)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if err := p.r.Client.Create(ctx, snapshot); err != nil {
			if apierrors.IsAlreadyExists(err) {
				names[name] = true
				continue
			}
			errs = append(errs, fmt.Errorf("creating EtcdSnapshot %s/%s of EtcdCluster %s: %w",
				snapshot.Namespace, snapshot.Name, p.cluster.Name, err))
			continue
		}
		names[name] = true
		created = append(created, *snapshot)
	}
	return created, errors.Join(errs...)
}

// nextBackupWait returns how long until the earliest member's next due time
// is reached, or zero when no future tick is known.
func (p *pass) nextBackupWait(snapshots []etcdv1alpha1.EtcdSnapshot, every time.Duration) time.Duration {
	var earliest time.Time
	for _, member := range p.membership.nonTerminating() {
		latest := newestScheduledSnapshotOfMember(snapshots, member.Name)
		if latest == nil {
			return 0
		}
		due := latest.CreationTimestamp.Add(every)
		if earliest.IsZero() || due.Before(earliest) {
			earliest = due
		}
	}
	if earliest.IsZero() {
		return 0
	}
	wait := earliest.Sub(p.now)
	if wait <= 0 {
		return 0
	}
	return wait
}

// snapshotFor renders the scheduled snapshot of member for the backup
// destination, named name and owned by the cluster.
func (p *pass) snapshotFor(member, name string,
	destination *etcdv1alpha1.EtcdSnapshotDestination) (*etcdv1alpha1.EtcdSnapshot, error) {
	snapshot := &etcdv1alpha1.EtcdSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: p.cluster.Namespace,
			Labels: map[string]string{
				etcdv1alpha1.EtcdClusterLabel:           p.cluster.Name,
				etcdv1alpha1.EtcdMemberLabel:            member,
				etcdv1alpha1.EtcdSnapshotScheduledLabel: "true",
			},
		},
		Spec: etcdv1alpha1.EtcdSnapshotSpec{
			Cluster:     p.cluster.Name,
			Member:      member,
			Destination: *destination.DeepCopy(),
		},
	}
	if err := own(p.cluster, snapshot, p.r.Scheme); err != nil {
		return nil, err
	}
	return snapshot, nil
}

// newestScheduledSnapshotOfMember returns the newest scheduled snapshot of
// member by creation time, breaking ties by name, or nil when there is none.
func newestScheduledSnapshotOfMember(snapshots []etcdv1alpha1.EtcdSnapshot, member string) *etcdv1alpha1.EtcdSnapshot {
	var latest *etcdv1alpha1.EtcdSnapshot
	for i := range snapshots {
		snapshot := &snapshots[i]
		if snapshot.Spec.Member != member || !scheduledSnapshot(snapshot) {
			continue
		}
		if latest == nil || newerSnapshot(snapshot, latest) {
			latest = snapshot
		}
	}
	return latest
}

// clusterSnapshots lists the snapshots of the cluster by spec.cluster, so no
// snapshot of another EtcdCluster in the namespace is read: the client takes
// them from the index the snapshot reconciler registers, or from the
// selectable field of the CRD when it talks straight to the API server.
func (p *pass) clusterSnapshots(ctx context.Context) ([]etcdv1alpha1.EtcdSnapshot, error) {
	var list etcdv1alpha1.EtcdSnapshotList
	if err := p.r.Client.List(ctx, &list, client.InNamespace(p.cluster.Namespace),
		client.MatchingFields{snapshotClusterField: p.cluster.Name}); err != nil {
		return nil, fmt.Errorf("listing the EtcdSnapshots of EtcdCluster %s: %w", p.cluster.Name, err)
	}
	return list.Items, nil
}

// pruneSnapshots prunes, per member, the scheduled snapshots the retention
// rule selects: see pruneCandidates. Snapshots a user created by hand and
// snapshots already being deleted are never touched.
func (p *pass) pruneSnapshots(ctx context.Context, snapshots []etcdv1alpha1.EtcdSnapshot, retention int) error {
	members := map[string]bool{}
	for i := range snapshots {
		if scheduledSnapshot(&snapshots[i]) {
			members[snapshots[i].Spec.Member] = true
		}
	}
	names := make([]string, 0, len(members))
	for member := range members {
		names = append(names, member)
	}
	slices.Sort(names)
	for _, member := range names {
		for _, snapshot := range pruneCandidates(snapshots, member, retention) {
			if err := p.pruneSnapshot(ctx, snapshot); err != nil {
				return err
			}
		}
	}
	return nil
}

// pruneSnapshot marks snapshot for pruning and deletes it.
func (p *pass) pruneSnapshot(ctx context.Context, snapshot *etcdv1alpha1.EtcdSnapshot) error {
	if snapshot.Annotations[etcdv1alpha1.EtcdSnapshotPruneAnnotation] != "true" {
		base := snapshot.DeepCopy()
		if snapshot.Annotations == nil {
			snapshot.Annotations = map[string]string{}
		}
		snapshot.Annotations[etcdv1alpha1.EtcdSnapshotPruneAnnotation] = "true"
		if err := p.r.Client.Patch(ctx, snapshot, client.MergeFrom(base)); err != nil {
			return fmt.Errorf("marking EtcdSnapshot %s/%s for pruning: %w", snapshot.Namespace, snapshot.Name, err)
		}
	}
	if err := p.r.Client.Delete(ctx, snapshot); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("deleting pruned EtcdSnapshot %s/%s: %w", snapshot.Namespace, snapshot.Name, err)
	}
	return nil
}
