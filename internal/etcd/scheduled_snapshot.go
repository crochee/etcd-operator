package etcd

import (
	"slices"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The life of a scheduled EtcdSnapshot as the backup schedule, the cluster
// queue and the retention see it: whether the schedule made it, whether it
// has finished, and which ones retention prunes.

// scheduledSnapshot reports whether snap is one the backup schedule created.
func scheduledSnapshot(snap *etcdv1alpha1.EtcdSnapshot) bool {
	return snap.Labels[etcdv1alpha1.EtcdSnapshotScheduledLabel] == "true"
}

// snapshotFinished reports whether snap reached a terminal phase. A Pending
// or Running snapshot, and one not observed yet, is still in flight: it is
// never pruned, does not count toward retention, and holds the cluster queue.
func snapshotFinished(snap *etcdv1alpha1.EtcdSnapshot) bool {
	switch snap.Status.Phase {
	case etcdv1alpha1.EtcdSnapshotPhaseSucceeded, etcdv1alpha1.EtcdSnapshotPhaseFailed:
		return true
	default:
		return false
	}
}

// pruneCandidates returns the scheduled snapshots of member that retention
// prunes: a Failed one once a newer scheduled snapshot of the member exists,
// and the Succeeded ones older than the newest retention. The newest
// scheduled snapshot stays even when Failed: the schedule derives its next
// due time from it. Snapshots still in flight are left alone; a snapshot a
// user created by hand is never returned.
func pruneCandidates(snapshots []etcdv1alpha1.EtcdSnapshot, member string, retention int) []*etcdv1alpha1.EtcdSnapshot {
	var succeeded, failed []*etcdv1alpha1.EtcdSnapshot
	var latest *etcdv1alpha1.EtcdSnapshot
	for i := range snapshots {
		snap := &snapshots[i]
		if snap.Spec.Member != member || !scheduledSnapshot(snap) || !snap.DeletionTimestamp.IsZero() {
			continue
		}
		if latest == nil || newerSnapshot(snap, latest) {
			latest = snap
		}
		switch snap.Status.Phase {
		case etcdv1alpha1.EtcdSnapshotPhaseFailed:
			failed = append(failed, snap)
		case etcdv1alpha1.EtcdSnapshotPhaseSucceeded:
			succeeded = append(succeeded, snap)
		}
	}
	if latest == nil {
		return nil
	}
	slices.SortFunc(succeeded, func(a, b *etcdv1alpha1.EtcdSnapshot) int {
		switch {
		case newerSnapshot(a, b):
			return -1
		case newerSnapshot(b, a):
			return 1
		default:
			return 0
		}
	})
	var pruned []*etcdv1alpha1.EtcdSnapshot
	for i := retention; i < len(succeeded); i++ {
		pruned = append(pruned, succeeded[i])
	}
	for _, snap := range failed {
		if snap != latest {
			pruned = append(pruned, snap)
		}
	}
	return pruned
}

// newerSnapshot reports whether a is newer than b: by creation time, then name.
func newerSnapshot(a, b *etcdv1alpha1.EtcdSnapshot) bool {
	if a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		return a.Name > b.Name
	}
	return b.CreationTimestamp.Before(&a.CreationTimestamp)
}
