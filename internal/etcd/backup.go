package etcd

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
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
	if err := p.createDueSnapshots(ctx, &snapshots, backup.Destination, every); err != nil {
		return 0, err
	}
	if err := p.pruneSnapshots(ctx, snapshots, int(*backup.Retention)); err != nil {
		return 0, err
	}
	return p.nextBackupWait(snapshots, every), nil
}

// createDueSnapshots creates the snapshot of every due member for the tick of
// this pass, skipping the names that already exist. A failure for one member
// does not stop the others; all failures are returned together.
func (p *pass) createDueSnapshots(ctx context.Context, snapshots *[]etcdv1alpha1.EtcdSnapshot,
	destination *etcdv1alpha1.EtcdSnapshotDestination, every time.Duration) error {
	tick := p.now.Unix()
	names := make(map[string]bool, len(*snapshots))
	for i := range *snapshots {
		names[(*snapshots)[i].Name] = true
	}
	var errs []error
	for _, member := range p.members {
		if !member.DeletionTimestamp.IsZero() {
			continue
		}
		latest := newestScheduledSnapshotOfMember(*snapshots, member.Name)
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
		*snapshots = append(*snapshots, *snapshot)
	}
	return errors.Join(errs...)
}

// nextBackupWait returns how long until the earliest member's next due time
// is reached, or zero when no future tick is known.
func (p *pass) nextBackupWait(snapshots []etcdv1alpha1.EtcdSnapshot, every time.Duration) time.Duration {
	var earliest time.Time
	for _, member := range p.members {
		if !member.DeletionTimestamp.IsZero() {
			continue
		}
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
		if snapshot.Spec.Member != member || snapshot.Labels[etcdv1alpha1.EtcdSnapshotScheduledLabel] != "true" {
			continue
		}
		if latest == nil || latest.CreationTimestamp.Before(&snapshot.CreationTimestamp) ||
			(snapshot.CreationTimestamp.Equal(&latest.CreationTimestamp) && snapshot.Name > latest.Name) {
			latest = snapshot
		}
	}
	return latest
}

// clusterSnapshots lists the snapshots of the cluster.
func (p *pass) clusterSnapshots(ctx context.Context) ([]etcdv1alpha1.EtcdSnapshot, error) {
	var list etcdv1alpha1.EtcdSnapshotList
	if err := p.r.Client.List(ctx, &list, client.InNamespace(p.cluster.Namespace)); err != nil {
		return nil, fmt.Errorf("listing the EtcdSnapshots of EtcdCluster %s: %w", p.cluster.Name, err)
	}
	snapshots := make([]etcdv1alpha1.EtcdSnapshot, 0, len(list.Items))
	for i := range list.Items {
		if list.Items[i].Spec.Cluster == p.cluster.Name {
			snapshots = append(snapshots, list.Items[i])
		}
	}
	return snapshots, nil
}

// pruneSnapshots keeps the newest retention scheduled snapshots of each
// member, marking every older one for pruning before deleting it. Snapshots
// a user created by hand are never pruned, and a snapshot already being
// deleted is left to the snapshot controller.
func (p *pass) pruneSnapshots(ctx context.Context, snapshots []etcdv1alpha1.EtcdSnapshot, retention int) error {
	byMember := map[string][]*etcdv1alpha1.EtcdSnapshot{}
	for i := range snapshots {
		snapshot := &snapshots[i]
		if snapshot.Labels[etcdv1alpha1.EtcdSnapshotScheduledLabel] != "true" || !snapshot.DeletionTimestamp.IsZero() {
			continue
		}
		byMember[snapshot.Spec.Member] = append(byMember[snapshot.Spec.Member], snapshot)
	}
	members := make([]string, 0, len(byMember))
	for member := range byMember {
		members = append(members, member)
	}
	slices.Sort(members)
	for _, member := range members {
		group := byMember[member]
		slices.SortFunc(group, func(a, b *etcdv1alpha1.EtcdSnapshot) int {
			if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
				if a.CreationTimestamp.Before(&b.CreationTimestamp) {
					return 1
				}
				return -1
			}
			return strings.Compare(b.Name, a.Name)
		})
		for i := retention; i < len(group); i++ {
			if err := p.pruneSnapshot(ctx, group[i]); err != nil {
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
