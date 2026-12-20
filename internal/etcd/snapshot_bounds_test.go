package etcd

import (
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

// The snapshot Job is bounded in time, gives the agent an explicit timeout,
// and runs with the pod security profile the operator's deployment uses.
func TestSnapshotJobIsBoundedAndHardened(t *testing.T) {
	h := newHarness(t)
	server, _ := snapshotS3(t)
	cluster, members := h.readyCluster("east", 1)
	snapshot := createS3Snapshot(t, h, objectName(t), cluster, members[0].Name, server.URL,
		"backups", "etcd/east-0.db")
	h.reconcileSnapshot(snapshot)
	job := jobOf(t, h, cluster.Namespace, snapshot.Name)
	if job.Spec.ActiveDeadlineSeconds == nil || *job.Spec.ActiveDeadlineSeconds <= 0 {
		t.Fatalf("the snapshot Job must set a positive activeDeadlineSeconds, got %v", job.Spec.ActiveDeadlineSeconds)
	}
	if want := int64(snapshotJobDeadline.Seconds()); *job.Spec.ActiveDeadlineSeconds != want {
		t.Errorf("activeDeadlineSeconds = %d, want %d", *job.Spec.ActiveDeadlineSeconds, want)
	}
	args := job.Spec.Template.Spec.Containers[0].Args
	if !slices.Contains(args, "--timeout="+snapshotJobTimeout.String()) {
		t.Errorf("the snapshot container should pass its bounded timeout, got args %v", args)
	}
	security := job.Spec.Template.Spec.SecurityContext
	if security == nil || security.SeccompProfile == nil ||
		security.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("the snapshot Pod should run with the RuntimeDefault seccomp profile, got %+v", security)
	}
}

// A snapshot reports its terminal transition once as a Kubernetes event.
func TestSnapshotEmitsEventOnTerminalTransition(t *testing.T) {
	h := newHarness(t)
	server, _ := snapshotS3(t)
	cluster, members := h.readyCluster("east", 1)
	snapshot := createS3Snapshot(t, h, objectName(t), cluster, members[0].Name, server.URL,
		"backups", "etcd/east-0.db")
	h.reconcileSnapshot(snapshot)
	job := jobOf(t, h, cluster.Namespace, snapshot.Name)
	finishSnapshotJob(t, h, job, `{"sizeBytes": 10, "revision": 7}`, false)
	h.reconcileSnapshot(snapshot)
	var found []string
	for {
		select {
		case event := <-h.recorder.Events:
			if strings.Contains(event, "SnapshotSucceeded") {
				found = append(found, event)
			}
		default:
			if len(found) != 1 {
				t.Errorf("expected one SnapshotSucceeded event, got %v", found)
			}
			return
		}
	}
}
