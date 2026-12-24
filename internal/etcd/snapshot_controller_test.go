package etcd

import (
	"context"
	"crypto/sha256"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

const testSnapshotAgentImage = "example.com/etcd-operator:test"

// snapshotS3 starts the S3-compatible endpoint of a snapshot test: the
// controller never talks to it, a Job does, and the test counts the requests
// to prove a user's delete leaves the object alone.
func snapshotS3(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var hits atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	return server, &hits
}

// createS3Snapshot creates a manual snapshot of member with an S3 destination.
func createS3Snapshot(t *testing.T, h *harness, name string, cluster *etcdv1alpha1.EtcdCluster,
	member, endpoint, bucket, key string) *etcdv1alpha1.EtcdSnapshot {
	t.Helper()
	snapshot := &etcdv1alpha1.EtcdSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: cluster.Namespace,
			Labels: map[string]string{
				etcdv1alpha1.EtcdClusterLabel: cluster.Name,
				etcdv1alpha1.EtcdMemberLabel:  member,
			},
		},
		Spec: etcdv1alpha1.EtcdSnapshotSpec{
			Cluster: cluster.Name,
			Member:  member,
			Destination: etcdv1alpha1.EtcdSnapshotDestination{
				S3: &etcdv1alpha1.EtcdS3Snapshot{
					Bucket:            bucket,
					Key:               key,
					Endpoint:          endpoint,
					Region:            "us-east-1",
					CredentialsSecret: corev1.LocalObjectReference{Name: "s3-creds"},
				},
			},
		},
	}
	if err := h.client.Create(context.Background(), snapshot); err != nil {
		t.Fatalf("creating EtcdSnapshot %s: %v", name, err)
	}
	return h.storedSnapshot(snapshot)
}

// jobOf reads the Job named snapshot's name.
func jobOf(t *testing.T, h *harness, namespace, name string) *batchv1.Job {
	t.Helper()
	target := &client.ObjectKey{Namespace: namespace, Name: name}
	job := &batchv1.Job{}
	if err := h.client.Get(context.Background(), *target, job); err != nil {
		t.Fatalf("reading Job %s: %v", target, err)
	}
	return job
}

// jobsIn lists the Jobs in the namespace.
func jobsIn(t *testing.T, h *harness, namespace string) []batchv1.Job {
	t.Helper()
	var list batchv1.JobList
	if err := h.client.List(context.Background(), &list, client.InNamespace(namespace)); err != nil {
		t.Fatalf("listing Jobs: %v", err)
	}
	return list.Items
}

// finishSnapshotJob plays the Job controller and kubelet: it gives the Job a
// Pod carrying message as its termination message, and marks the Job complete
// or failed.
func finishSnapshotJob(t *testing.T, h *harness, job *batchv1.Job, message string, failed bool) {
	t.Helper()
	ctx := context.Background()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      job.Name + "-pod",
			Namespace: job.Namespace,
			Labels: map[string]string{
				"job-name":           job.Name,
				batchv1.JobNameLabel: job.Name,
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "snapshot", Image: testSnapshotAgentImage}},
		},
	}
	if err := h.client.Create(ctx, pod); err != nil {
		t.Fatalf("creating the Pod of Job %s: %v", job.Name, err)
	}
	terminated := &corev1.ContainerStateTerminated{ExitCode: 0, Message: message}
	pod.Status = corev1.PodStatus{
		Phase: corev1.PodSucceeded,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  "snapshot",
			State: corev1.ContainerState{Terminated: terminated},
		}},
	}
	if failed {
		pod.Status.Phase = corev1.PodFailed
		terminated.ExitCode = 1
	}
	if err := h.client.Status().Update(ctx, pod); err != nil {
		t.Fatalf("updating the status of the Pod of Job %s: %v", job.Name, err)
	}
	started := metav1.NewTime(h.now.Add(-time.Minute))
	completed := metav1.NewTime(h.now)
	stored := jobOf(t, h, job.Namespace, job.Name)
	stored.Status.StartTime = &started
	if failed {
		stored.Status.Failed = 1
		stored.Status.Conditions = []batchv1.JobCondition{
			{Type: batchv1.JobFailureTarget, Status: corev1.ConditionTrue,
				Reason: "BackoffLimitExceeded", Message: "Job has reached the specified backoff limit"},
			{Type: batchv1.JobFailed, Status: corev1.ConditionTrue,
				Reason: "BackoffLimitExceeded", Message: "Job has reached the specified backoff limit"},
		}
	} else {
		stored.Status.Succeeded = 1
		stored.Status.CompletionTime = &completed
		stored.Status.Conditions = []batchv1.JobCondition{
			{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue},
			{Type: batchv1.JobComplete, Status: corev1.ConditionTrue},
		}
	}
	if err := h.client.Status().Update(ctx, stored); err != nil {
		t.Fatalf("updating the status of Job %s: %v", job.Name, err)
	}
}

func hasArg(args []string, want string) bool { return slices.Contains(args, want) }

// A snapshot of a ready member converges to a Job that mounts the member's
// admin credential, the trust bundle and the S3 credentials, and runs the
// snapshot-save agent as a non-root user without a service account token.
// Once the Job succeeds the snapshot records its size, revision and location.
func TestSnapshotS3Success(t *testing.T) {
	h := newHarness(t)
	server, hits := snapshotS3(t)
	cluster, members := h.readyCluster("east", 1)
	snapshot := createS3Snapshot(t, h, objectName(t), cluster, members[0].Name, server.URL,
		"backups", "etcd/east-0.db")

	h.counter.writes = 0
	result := h.reconcileSnapshot(snapshot)
	if result.RequeueAfter == 0 {
		t.Error("a snapshot whose Job is running should requeue")
	}
	stored := h.storedSnapshot(snapshot)
	if !slices.Contains(stored.Finalizers, etcdv1alpha1.EtcdSnapshotFinalizer) {
		t.Errorf("the snapshot should carry its finalizer, got %v", stored.Finalizers)
	}
	if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseRunning || stored.Status.JobName != snapshot.Name ||
		stored.Status.StartedAt == nil || stored.Status.Location != "" {
		t.Errorf("a snapshot with its Job created should be Running with the Job name and start time, got %+v", stored.Status)
	}

	job := jobOf(t, h, cluster.Namespace, snapshot.Name)
	owner := metav1.GetControllerOf(job)
	if owner == nil || owner.Kind != "EtcdSnapshot" || owner.Name != snapshot.Name || owner.UID != stored.UID {
		t.Errorf("the Job should be owned by the EtcdSnapshot, got %+v", owner)
	}
	if job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 {
		t.Errorf("the Job should not retry: backoffLimit 0, got %v", job.Spec.BackoffLimit)
	}
	podSpec := job.Spec.Template.Spec
	if podSpec.AutomountServiceAccountToken == nil || *podSpec.AutomountServiceAccountToken {
		t.Error("the Job Pod should mount no service account token")
	}
	if podSpec.RestartPolicy != corev1.RestartPolicyNever {
		t.Errorf("the Job Pod should restart never, got %q", podSpec.RestartPolicy)
	}
	if podSpec.SecurityContext == nil || !ptr.Deref(podSpec.SecurityContext.RunAsNonRoot, false) ||
		ptr.Deref(podSpec.SecurityContext.RunAsUser, 0) == 0 {
		t.Errorf("the Job Pod should run as non-root, got %+v", podSpec.SecurityContext)
	}
	if len(podSpec.Containers) != 1 {
		t.Fatalf("the Job Pod should have one container, got %d", len(podSpec.Containers))
	}
	container := podSpec.Containers[0]
	if container.Image != testSnapshotAgentImage {
		t.Errorf("the Job container should run the agent image, got %q", container.Image)
	}
	if container.SecurityContext == nil || !ptr.Deref(container.SecurityContext.RunAsNonRoot, false) ||
		ptr.Deref(container.SecurityContext.AllowPrivilegeEscalation, true) {
		t.Errorf("the Job container should be non-root and unprivileged, got %+v", container.SecurityContext)
	}
	if len(container.Command) != 2 || container.Command[0] != "/etcd-operator" || container.Command[1] != "snapshot-save" {
		t.Errorf("the Job should run /etcd-operator snapshot-save, got %v", container.Command)
	}
	for _, want := range []string{
		"--endpoint=" + ClientURL(cluster, "east-0"),
		"--ca-cert=/etc/etcd/ca/ca.crt",
		"--client-cert=/etc/etcd/admin/tls.crt",
		"--client-key=/etc/etcd/admin/tls.key",
		"--bucket=backups",
		"--key=etcd/east-0.db",
		"--region=us-east-1",
		"--s3-endpoint=" + server.URL,
		"--credentials-dir=/etc/etcd-snapshot",
	} {
		if !hasArg(container.Args, want) {
			t.Errorf("the Job args should carry %q, got %v", want, container.Args)
		}
	}
	if _, ok := job.Spec.Template.Labels[etcdv1alpha1.EtcdClusterLabel]; ok {
		t.Errorf("the Job Pod must carry no cluster label: the member Services select on it, got %v", job.Spec.Template.Labels)
	}
	if job.Spec.Template.Labels[etcdv1alpha1.EtcdMemberLabel] != snapshot.Spec.Member {
		t.Errorf("the Job Pod should carry the member label, got %v", job.Spec.Template.Labels)
	}
	volumes := map[string]corev1.Volume{}
	for _, volume := range podSpec.Volumes {
		volumes[volume.Name] = volume
	}
	if v, ok := volumes["admin"]; !ok || v.Secret == nil || v.Secret.SecretName != cluster.Name+"-admin" {
		t.Errorf("the Job should mount the admin Secret, got %+v", v)
	}
	if v, ok := volumes["ca"]; !ok || v.ConfigMap == nil || v.ConfigMap.Name != cluster.Name+"-trusted-ca" {
		t.Errorf("the Job should mount the trusted CA ConfigMap, got %+v", v)
	}
	if v, ok := volumes["snapshot-credentials"]; !ok || v.Secret == nil || v.Secret.SecretName != "s3-creds" {
		t.Errorf("the Job should mount the S3 credentials Secret, got %+v", v)
	}
	mounts := map[string]corev1.VolumeMount{}
	for _, mount := range container.VolumeMounts {
		mounts[mount.Name] = mount
	}
	for name, path := range map[string]string{
		"admin":                "/etc/etcd/admin",
		"ca":                   "/etc/etcd/ca",
		"snapshot-credentials": "/etc/etcd-snapshot",
	} {
		if mount, ok := mounts[name]; !ok || mount.MountPath != path || !mount.ReadOnly {
			t.Errorf("the Job should mount %s read-only at %s, got %+v", name, path, mount)
		}
	}

	// A settled Running pass writes nothing.
	h.counter.writes = 0
	h.reconcileSnapshot(snapshot)
	if h.counter.writes != 0 {
		t.Errorf("a settled Running pass should write nothing, made %d writes", h.counter.writes)
	}

	finishSnapshotJob(t, h, job, `{"sizeBytes": 123456, "revision": 42}`, false)
	h.counter.writes = 0
	result = h.reconcileSnapshot(snapshot)
	if result.RequeueAfter != 0 {
		t.Errorf("a Succeeded snapshot should not requeue, got %v", result.RequeueAfter)
	}
	stored = h.storedSnapshot(snapshot)
	if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseSucceeded || stored.Status.Reason != "" ||
		stored.Status.JobName != snapshot.Name || stored.Status.Location != "s3://backups/etcd/east-0.db" ||
		stored.Status.SizeBytes != 123456 || stored.Status.Revision != 42 {
		t.Errorf("the snapshot should report its success, got %+v", stored.Status)
	}
	wantStarted := metav1.NewTime(h.now.Add(-time.Minute))
	if stored.Status.StartedAt == nil || !stored.Status.StartedAt.Equal(&wantStarted) {
		t.Errorf("startedAt should be the Job's start time %v, got %v", wantStarted, stored.Status.StartedAt)
	}
	if stored.Status.CompletedAt == nil || !stored.Status.CompletedAt.Time.Equal(h.now) {
		t.Errorf("completedAt should be the pass time %v, got %v", h.now, stored.Status.CompletedAt)
	}

	// A settled Succeeded pass writes nothing at all.
	before := h.versionsOf(cluster.Namespace)
	h.counter.writes = 0
	h.reconcileSnapshot(snapshot)
	if h.counter.writes != 0 {
		t.Errorf("a settled Succeeded pass should write nothing, made %d writes", h.counter.writes)
	}
	after := h.versionsOf(cluster.Namespace)
	for key, version := range before {
		if after[key] != version {
			t.Errorf("%s changed resourceVersion from %s to %s on a settled pass", key, version, after[key])
		}
	}
	if hits.Load() != 0 {
		t.Errorf("the controller should never talk to S3 itself, saw %d requests", hits.Load())
	}
}

// A Job that failed leaves the snapshot Failed for good: the controller does
// not retry, and no second Job is created.
func TestSnapshotJobFailureIsTerminal(t *testing.T) {
	h := newHarness(t)
	server, _ := snapshotS3(t)
	cluster, members := h.readyCluster("east", 1)
	snapshot := createS3Snapshot(t, h, objectName(t), cluster, members[0].Name, server.URL,
		"backups", "etcd/east-0.db")
	h.reconcileSnapshot(snapshot)
	job := jobOf(t, h, cluster.Namespace, snapshot.Name)

	finishSnapshotJob(t, h, job, "", true)
	h.counter.writes = 0
	result := h.reconcileSnapshot(snapshot)
	if result.RequeueAfter != 0 {
		t.Errorf("a Failed snapshot should not requeue, got %v", result.RequeueAfter)
	}
	stored := h.storedSnapshot(snapshot)
	if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseFailed ||
		stored.Status.Reason != etcdv1alpha1.ReasonSnapshotJobFailed ||
		stored.Status.CompletedAt == nil || stored.Status.StartedAt == nil || stored.Status.JobName != snapshot.Name {
		t.Errorf("a failed Job should leave the snapshot Failed with JobFailed and its times, got %+v", stored.Status)
	}

	h.counter.writes = 0
	h.reconcileSnapshot(snapshot)
	if h.counter.writes != 0 {
		t.Errorf("a terminal Failed snapshot should write nothing, made %d writes", h.counter.writes)
	}
	if jobs := jobsIn(t, h, cluster.Namespace); len(jobs) != 1 {
		t.Errorf("a failed snapshot should not retry its Job, got %d Jobs", len(jobs))
	}
}

// A Job that succeeded with a termination message that is not a snapshot
// result leaves the snapshot Failed for good with InvalidResult.
func TestSnapshotInvalidResultIsTerminal(t *testing.T) {
	h := newHarness(t)
	server, _ := snapshotS3(t)
	cluster, members := h.readyCluster("east", 1)
	snapshot := createS3Snapshot(t, h, objectName(t), cluster, members[0].Name, server.URL,
		"backups", "etcd/east-0.db")
	h.reconcileSnapshot(snapshot)
	job := jobOf(t, h, cluster.Namespace, snapshot.Name)
	finishSnapshotJob(t, h, job, "not a snapshot result", false)

	h.counter.writes = 0
	result := h.reconcileSnapshot(snapshot)
	if result.RequeueAfter != 0 {
		t.Errorf("a terminal failure should not requeue, got %v", result.RequeueAfter)
	}
	stored := h.storedSnapshot(snapshot)
	if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseFailed ||
		stored.Status.Reason != etcdv1alpha1.ReasonSnapshotInvalidResult ||
		stored.Status.CompletedAt == nil || stored.Status.JobName != snapshot.Name {
		t.Errorf("an invalid termination message should fail the snapshot with InvalidResult, got %+v", stored.Status)
	}
	h.counter.writes = 0
	h.reconcileSnapshot(snapshot)
	if h.counter.writes != 0 {
		t.Errorf("a terminal Failed snapshot should write nothing, made %d writes", h.counter.writes)
	}
}

// A pre-existing Job or claim named after a snapshot that belongs to
// something else fails the snapshot for good with ForeignObject: the
// controller neither adopts it nor retries.
func TestSnapshotForeignObjectFails(t *testing.T) {
	t.Run("job", func(t *testing.T) {
		h := newHarness(t)
		server, _ := snapshotS3(t)
		cluster, members := h.readyCluster("east", 1)
		snapshot := createS3Snapshot(t, h, objectName(t), cluster, members[0].Name, server.URL,
			"backups", "etcd/east-0.db")
		foreign := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: snapshot.Name, Namespace: cluster.Namespace},
			Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers:    []corev1.Container{{Name: "foreign", Image: "example.com/foreign:test"}},
			}}},
		}
		if err := h.client.Create(context.Background(), foreign); err != nil {
			t.Fatalf("creating the foreign Job: %v", err)
		}

		result := h.reconcileSnapshot(snapshot)
		if result.RequeueAfter != 0 {
			t.Errorf("a terminal failure should not requeue, got %v", result.RequeueAfter)
		}
		stored := h.storedSnapshot(snapshot)
		if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseFailed ||
			stored.Status.Reason != etcdv1alpha1.ReasonSnapshotForeignObject || stored.Status.CompletedAt == nil {
			t.Errorf("a foreign Job should fail the snapshot with ForeignObject, got %+v", stored.Status)
		}
		storedForeign := jobOf(t, h, cluster.Namespace, snapshot.Name)
		if owner := metav1.GetControllerOf(storedForeign); owner != nil {
			t.Errorf("the foreign Job should keep no controller owner, got %+v", owner)
		}
		h.counter.writes = 0
		h.reconcileSnapshot(snapshot)
		if h.counter.writes != 0 {
			t.Errorf("a terminal Failed snapshot should write nothing, made %d writes", h.counter.writes)
		}
	})

	t.Run("claim", func(t *testing.T) {
		h := newHarness(t)
		cluster, members := h.readyCluster("east", 1)
		name := objectName(t)
		foreign := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-data", Namespace: cluster.Namespace},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
				},
			},
		}
		if err := h.client.Create(context.Background(), foreign); err != nil {
			t.Fatalf("creating the foreign claim: %v", err)
		}
		snapshot := createPVCSnapshot(t, h, name, cluster, members[0].Name, "1Gi", "fast")

		result := h.reconcileSnapshot(snapshot)
		if result.RequeueAfter != 0 {
			t.Errorf("a terminal failure should not requeue, got %v", result.RequeueAfter)
		}
		stored := h.storedSnapshot(snapshot)
		if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseFailed ||
			stored.Status.Reason != etcdv1alpha1.ReasonSnapshotForeignObject || stored.Status.CompletedAt == nil {
			t.Errorf("a foreign claim should fail the snapshot with ForeignObject, got %+v", stored.Status)
		}
		if jobs := jobsIn(t, h, cluster.Namespace); len(jobs) != 0 {
			t.Errorf("a snapshot whose claim is foreign should create no Job, got %d", len(jobs))
		}
		h.counter.writes = 0
		h.reconcileSnapshot(snapshot)
		if h.counter.writes != 0 {
			t.Errorf("a terminal Failed snapshot should write nothing, made %d writes", h.counter.writes)
		}
	})

	t.Run("claim owned by another controller", func(t *testing.T) {
		h := newHarness(t)
		cluster, members := h.readyCluster("east", 1)
		name := objectName(t)
		snapshot := createPVCSnapshot(t, h, name, cluster, members[0].Name, "1Gi", "fast")
		claim, err := SnapshotClaim(snapshot)
		if err != nil {
			t.Fatalf("rendering the claim of the snapshot: %v", err)
		}
		foreign := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      claim.Name,
				Namespace: cluster.Namespace,
				Labels:    claim.Labels,
			},
			Spec: claim.Spec,
		}
		if err := own(cluster, foreign, etcdScheme); err != nil {
			t.Fatalf("owning the foreign claim by the cluster: %v", err)
		}
		if err := h.client.Create(context.Background(), foreign); err != nil {
			t.Fatalf("creating the controlled foreign claim: %v", err)
		}

		result := h.reconcileSnapshot(snapshot)
		if result.RequeueAfter != 0 {
			t.Errorf("a terminal failure should not requeue, got %v", result.RequeueAfter)
		}
		stored := h.storedSnapshot(snapshot)
		if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseFailed ||
			stored.Status.Reason != etcdv1alpha1.ReasonSnapshotForeignObject {
			t.Errorf("a claim controlled by another owner should fail with ForeignObject, got %+v", stored.Status)
		}
	})
}

// A manual snapshot whose name is longer than the Job name limit still gets a
// Job, deterministically named after a prefix of the snapshot and a hash of
// its name, and status.jobName records the Job's name.
func TestSnapshotLongNameCreatesJob(t *testing.T) {
	h := newHarness(t)
	server, _ := snapshotS3(t)
	cluster, members := h.readyCluster("east", 1)
	name := strings.Repeat("m", 70)
	snapshot := createS3Snapshot(t, h, name, cluster, members[0].Name, server.URL,
		"backups", "etcd/east-0.db")

	sum := sha256.Sum256([]byte(name))
	wantJobName := strings.TrimRight(name[:54], "-") + "-" + fmt.Sprintf("%x", sum)[:8]
	if len(wantJobName) > 63 {
		t.Fatalf("the test's derived Job name %q exceeds 63 characters", wantJobName)
	}

	result := h.reconcileSnapshot(snapshot)
	if result.RequeueAfter == 0 {
		t.Error("a snapshot whose Job is running should requeue")
	}
	stored := h.storedSnapshot(snapshot)
	if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseRunning || stored.Status.JobName != wantJobName ||
		stored.Status.StartedAt == nil {
		t.Errorf("a long-named snapshot should run Job %q, got %+v", wantJobName, stored.Status)
	}
	job := jobOf(t, h, cluster.Namespace, wantJobName)
	owner := metav1.GetControllerOf(job)
	if owner == nil || owner.Kind != "EtcdSnapshot" || owner.Name != name || owner.UID != stored.UID {
		t.Errorf("the Job should be owned by the long-named EtcdSnapshot, got %+v", owner)
	}
	if job.Labels[etcdv1alpha1.EtcdMemberLabel] != snapshot.Spec.Member ||
		job.Labels[etcdv1alpha1.EtcdSnapshotLabel] == "" || len(job.Labels[etcdv1alpha1.EtcdSnapshotLabel]) > 63 {
		t.Errorf("the Job should carry a valid member and snapshot label, got %v", job.Labels)
	}
	if err := h.client.Get(context.Background(),
		client.ObjectKey{Namespace: cluster.Namespace, Name: name}, &batchv1.Job{}); !apierrors.IsNotFound(err) {
		t.Errorf("no Job should be created under the overlong snapshot name, got %v", err)
	}

	h.counter.writes = 0
	h.reconcileSnapshot(snapshot)
	if h.counter.writes != 0 {
		t.Errorf("a settled Running pass should write nothing, made %d writes", h.counter.writes)
	}

	finishSnapshotJob(t, h, job, `{"sizeBytes": 321, "revision": 7}`, false)
	result = h.reconcileSnapshot(snapshot)
	if result.RequeueAfter != 0 {
		t.Errorf("a Succeeded snapshot should not requeue, got %v", result.RequeueAfter)
	}
	stored = h.storedSnapshot(snapshot)
	if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseSucceeded || stored.Status.JobName != wantJobName ||
		stored.Status.SizeBytes != 321 || stored.Status.Revision != 7 {
		t.Errorf("the long-named snapshot should succeed with the derived Job name, got %+v", stored.Status)
	}
}

// A snapshot waits in Pending while its member is not Ready, and starts its
// Job once the member answers.
func TestSnapshotWaitsForMemberNotReady(t *testing.T) {
	h := newHarness(t)
	server, _ := snapshotS3(t)
	cluster, members := h.readyCluster("east", 1)
	member := h.storedMember(&members[0])
	member.Status.Ready = false
	if err := h.client.Status().Update(context.Background(), member); err != nil {
		t.Fatalf("marking the member not Ready: %v", err)
	}
	snapshot := createS3Snapshot(t, h, objectName(t), cluster, members[0].Name, server.URL,
		"backups", "etcd/east-0.db")

	h.counter.writes = 0
	result := h.reconcileSnapshot(snapshot)
	if result.RequeueAfter == 0 {
		t.Error("a Pending snapshot should requeue")
	}
	stored := h.storedSnapshot(snapshot)
	if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhasePending ||
		stored.Status.Reason != etcdv1alpha1.ReasonSnapshotMemberNotReady {
		t.Errorf("the snapshot should wait for its member, got %+v", stored.Status)
	}
	if jobs := jobsIn(t, h, cluster.Namespace); len(jobs) != 0 {
		t.Errorf("a snapshot whose member is not Ready should create no Job, got %d", len(jobs))
	}

	// A settled Pending pass writes nothing.
	h.counter.writes = 0
	h.reconcileSnapshot(snapshot)
	if h.counter.writes != 0 {
		t.Errorf("a settled Pending pass should write nothing, made %d writes", h.counter.writes)
	}

	member = h.storedMember(member)
	member.Status.Ready = true
	if err := h.client.Status().Update(context.Background(), member); err != nil {
		t.Fatalf("marking the member Ready: %v", err)
	}
	h.reconcileSnapshot(snapshot)
	stored = h.storedSnapshot(snapshot)
	if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseRunning || stored.Status.JobName != snapshot.Name {
		t.Errorf("the snapshot should start once its member is Ready, got %+v", stored.Status)
	}
	jobOf(t, h, cluster.Namespace, snapshot.Name)
}

// A snapshot whose member is gone, terminating, or of a cluster that does
// not exist fails for good with MemberUnavailable.
func TestSnapshotMemberUnavailable(t *testing.T) {
	t.Run("cluster missing", func(t *testing.T) {
		h := newHarness(t)
		namespace := newNamespace(t, h.client)
		snapshot := &etcdv1alpha1.EtcdSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: objectName(t), Namespace: namespace},
			Spec: etcdv1alpha1.EtcdSnapshotSpec{
				Cluster: "missing-cluster",
				Member:  "missing-cluster-0",
				Destination: etcdv1alpha1.EtcdSnapshotDestination{
					S3: &etcdv1alpha1.EtcdS3Snapshot{
						Bucket: "backups", Key: "etcd/snap.db", Region: "us-east-1",
						CredentialsSecret: corev1.LocalObjectReference{Name: "s3-creds"},
					},
				},
			},
		}
		if err := h.client.Create(context.Background(), snapshot); err != nil {
			t.Fatalf("creating the EtcdSnapshot: %v", err)
		}
		result := h.reconcileSnapshot(snapshot)
		if result.RequeueAfter != 0 {
			t.Errorf("a terminal failure should not requeue, got %v", result.RequeueAfter)
		}
		stored := h.storedSnapshot(snapshot)
		if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseFailed ||
			stored.Status.Reason != etcdv1alpha1.ReasonSnapshotMemberUnavailable || stored.Status.CompletedAt == nil {
			t.Errorf("a snapshot of a missing cluster should fail, got %+v", stored.Status)
		}
		if jobs := jobsIn(t, h, namespace); len(jobs) != 0 {
			t.Errorf("a failed snapshot should create no Job, got %d", len(jobs))
		}
		h.counter.writes = 0
		h.reconcileSnapshot(snapshot)
		if h.counter.writes != 0 {
			t.Errorf("a terminal Failed snapshot should write nothing, made %d writes", h.counter.writes)
		}
	})

	t.Run("member missing", func(t *testing.T) {
		h := newHarness(t)
		server, _ := snapshotS3(t)
		cluster, _ := h.readyCluster("east", 1)
		snapshot := createS3Snapshot(t, h, objectName(t), cluster, "east-9", server.URL,
			"backups", "etcd/east-9.db")
		h.reconcileSnapshot(snapshot)
		stored := h.storedSnapshot(snapshot)
		if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseFailed ||
			stored.Status.Reason != etcdv1alpha1.ReasonSnapshotMemberUnavailable || stored.Status.CompletedAt == nil {
			t.Errorf("a snapshot of a missing member should fail, got %+v", stored.Status)
		}
		if jobs := jobsIn(t, h, cluster.Namespace); len(jobs) != 0 {
			t.Errorf("a snapshot of a missing member should create no Job, got %d", len(jobs))
		}
	})

	t.Run("member terminating", func(t *testing.T) {
		h := newHarness(t)
		server, _ := snapshotS3(t)
		cluster, members := h.readyCluster("east", 1)
		snapshot := createS3Snapshot(t, h, objectName(t), cluster, members[0].Name, server.URL,
			"backups", "etcd/east-0.db")
		if err := h.client.Delete(context.Background(), &members[0]); err != nil {
			t.Fatalf("deleting the member: %v", err)
		}
		h.reconcileSnapshot(snapshot)
		stored := h.storedSnapshot(snapshot)
		if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseFailed ||
			stored.Status.Reason != etcdv1alpha1.ReasonSnapshotMemberUnavailable || stored.Status.CompletedAt == nil {
			t.Errorf("a snapshot of a terminating member should fail, got %+v", stored.Status)
		}
		if jobs := jobsIn(t, h, cluster.Namespace); len(jobs) != 0 {
			t.Errorf("a snapshot of a terminating member should create no Job, got %d", len(jobs))
		}
	})
}

// At most one snapshot of a cluster runs at a time: a later snapshot waits
// in Pending with AnotherSnapshotRunning, naming the snapshot in its way, and
// starts once that one finishes.
func TestSnapshotAnotherSnapshotRunning(t *testing.T) {
	h := newHarness(t)
	server, _ := snapshotS3(t)
	cluster, members := h.readyCluster("east", 1)
	base := objectName(t)
	first := createS3Snapshot(t, h, base+"-a", cluster, members[0].Name, server.URL, "backups", "etcd/a.db")
	second := createS3Snapshot(t, h, base+"-b", cluster, members[0].Name, server.URL, "backups", "etcd/b.db")

	h.reconcileSnapshot(first)
	h.reconcileSnapshot(second)
	stored := h.storedSnapshot(second)
	if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhasePending ||
		stored.Status.Reason != etcdv1alpha1.ReasonSnapshotAnotherRunning {
		t.Errorf("the second snapshot should wait for the first, got %+v", stored.Status)
	}
	if !strings.Contains(stored.Status.Message, first.Name) {
		t.Errorf("the message should name the snapshot in the way %s, got %q", first.Name, stored.Status.Message)
	}
	if err := h.client.Get(context.Background(),
		client.ObjectKey{Namespace: cluster.Namespace, Name: second.Name}, &batchv1.Job{}); !apierrors.IsNotFound(err) {
		t.Errorf("the waiting snapshot should create no Job, got %v", err)
	}

	// A settled waiting pass writes nothing.
	h.counter.writes = 0
	result := h.reconcileSnapshot(second)
	if result.RequeueAfter == 0 {
		t.Error("a waiting snapshot should requeue")
	}
	if h.counter.writes != 0 {
		t.Errorf("a settled waiting pass should write nothing, made %d writes", h.counter.writes)
	}

	firstJob := jobOf(t, h, cluster.Namespace, first.Name)
	finishSnapshotJob(t, h, firstJob, `{"sizeBytes": 10, "revision": 7}`, false)
	h.reconcileSnapshot(first)
	h.reconcileSnapshot(second)
	stored = h.storedSnapshot(second)
	if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseRunning || stored.Status.JobName != second.Name {
		t.Errorf("the second snapshot should start once the first finished, got %+v", stored.Status)
	}
	jobOf(t, h, cluster.Namespace, second.Name)
}

// Snapshots serialize per cluster: a snapshot in flight of another EtcdCluster
// in the namespace, even one naming the same member and ordered first, is not
// in the way. The reconciler asks for spec.cluster alone.
func TestSnapshotIsNotBlockedByASnapshotOfAnotherCluster(t *testing.T) {
	h := newHarness(t)
	server, _ := snapshotS3(t)
	cluster, members := h.readyCluster("east", 1)
	other := &etcdv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{Name: "west", Namespace: cluster.Namespace}}
	// a- sorts before the snapshot of east when the two share a second.
	createS3Snapshot(t, h, "a-west", other, members[0].Name, server.URL, "backups", "etcd/west.db")
	snapshot := createS3Snapshot(t, h, objectName(t), cluster, members[0].Name, server.URL, "backups", "etcd/east.db")

	h.reconcileSnapshot(snapshot)
	stored := h.storedSnapshot(snapshot)
	if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseRunning || stored.Status.JobName != snapshot.Name {
		t.Errorf("a snapshot in flight of west should not be in the way, got %+v", stored.Status)
	}
	jobOf(t, h, cluster.Namespace, snapshot.Name)
}

// Deleting a snapshot of a user releases its finalizer and leaves S3 alone.
func TestSnapshotDeletionReleasesFinalizerWithoutS3Requests(t *testing.T) {
	h := newHarness(t)
	server, hits := snapshotS3(t)
	cluster, members := h.readyCluster("east", 1)
	snapshot := createS3Snapshot(t, h, objectName(t), cluster, members[0].Name, server.URL,
		"backups", "etcd/east-0.db")
	h.reconcileSnapshot(snapshot)
	stored := h.storedSnapshot(snapshot)
	if !slices.Contains(stored.Finalizers, etcdv1alpha1.EtcdSnapshotFinalizer) {
		t.Fatalf("the snapshot should carry its finalizer before deletion, got %v", stored.Finalizers)
	}
	if err := h.client.Delete(context.Background(), stored); err != nil {
		t.Fatalf("deleting the EtcdSnapshot: %v", err)
	}
	h.counter.writes = 0
	result := h.reconcileSnapshot(snapshot)
	if result.RequeueAfter != 0 {
		t.Errorf("a released snapshot should not requeue, got %v", result.RequeueAfter)
	}
	remaining := &etcdv1alpha1.EtcdSnapshot{}
	err := h.client.Get(context.Background(), client.ObjectKeyFromObject(snapshot), remaining)
	switch {
	case apierrors.IsNotFound(err):
	case err != nil:
		t.Fatalf("reading the deleted EtcdSnapshot: %v", err)
	case len(remaining.Finalizers) != 0:
		t.Errorf("the finalizer should have been released, got %v", remaining.Finalizers)
	}
	if hits.Load() != 0 {
		t.Errorf("deleting a snapshot without prune must not touch S3, saw %d requests", hits.Load())
	}
	h.counter.writes = 0
	h.reconcileSnapshot(snapshot)
	if h.counter.writes != 0 {
		t.Errorf("reconciling a deleted snapshot should write nothing, made %d writes", h.counter.writes)
	}
}

// Without the agent image there is no Job to run: the snapshot fails with
// AgentImageMissing.
func TestSnapshotAgentImageMissing(t *testing.T) {
	h := newHarness(t)
	server, _ := snapshotS3(t)
	cluster, members := h.readyCluster("east", 1)
	snapshot := createS3Snapshot(t, h, objectName(t), cluster, members[0].Name, server.URL,
		"backups", "etcd/east-0.db")

	options := h.snapshotReconciler.Options
	options.SnapshotAgentImage = ""
	reconciler := &EtcdSnapshotReconciler{Options: options}
	result, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(snapshot)})
	if err != nil {
		t.Fatalf("reconciling the EtcdSnapshot: %v", err)
	}
	if result.RequeueAfter != 0 {
		t.Errorf("a terminal failure should not requeue, got %v", result.RequeueAfter)
	}
	stored := h.storedSnapshot(snapshot)
	if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseFailed ||
		stored.Status.Reason != etcdv1alpha1.ReasonSnapshotAgentImageMissing || stored.Status.CompletedAt == nil {
		t.Errorf("a snapshot without an agent image should fail, got %+v", stored.Status)
	}
	if jobs := jobsIn(t, h, cluster.Namespace); len(jobs) != 0 {
		t.Errorf("a snapshot without an agent image should create no Job, got %d", len(jobs))
	}
}

// createPVCSnapshot creates a manual snapshot of member with a PVC
// destination.
func createPVCSnapshot(t *testing.T, h *harness, name string, cluster *etcdv1alpha1.EtcdCluster,
	member, size, storageClassName string) *etcdv1alpha1.EtcdSnapshot {
	t.Helper()
	snapshot := &etcdv1alpha1.EtcdSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: cluster.Namespace,
			Labels: map[string]string{
				etcdv1alpha1.EtcdClusterLabel: cluster.Name,
				etcdv1alpha1.EtcdMemberLabel:  member,
			},
		},
		Spec: etcdv1alpha1.EtcdSnapshotSpec{
			Cluster: cluster.Name,
			Member:  member,
			Destination: etcdv1alpha1.EtcdSnapshotDestination{
				PVC: &etcdv1alpha1.EtcdSnapshotPVC{
					Size:             resource.MustParse(size),
					StorageClassName: ptr.To(storageClassName),
				},
			},
		},
	}
	if err := h.client.Create(context.Background(), snapshot); err != nil {
		t.Fatalf("creating EtcdSnapshot %s: %v", name, err)
	}
	return h.storedSnapshot(snapshot)
}

// snapshotClaimOf reads the claim named name.
func snapshotClaimOf(t *testing.T, h *harness, namespace, name string) *corev1.PersistentVolumeClaim {
	t.Helper()
	claim := &corev1.PersistentVolumeClaim{}
	key := client.ObjectKey{Namespace: namespace, Name: name}
	if err := h.client.Get(context.Background(), key, claim); err != nil {
		t.Fatalf("reading claim %s: %v", key, err)
	}
	return claim
}

// A snapshot with a PVC destination creates its own claim and a Job that
// writes the snapshot to it. The claim is not awaited Bound: with a
// WaitForFirstConsumer storage class it binds only once the Job's Pod
// schedules. The claim is not owned by the snapshot: deleting the snapshot
// without prune keeps the data.
func TestSnapshotPVCSuccess(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 1)
	name := objectName(t)
	snapshot := createPVCSnapshot(t, h, name, cluster, members[0].Name, "1Gi", "fast")

	h.counter.writes = 0
	result := h.reconcileSnapshot(snapshot)
	if result.RequeueAfter == 0 {
		t.Error("a snapshot whose Job is running should requeue")
	}
	stored := h.storedSnapshot(snapshot)
	if !slices.Contains(stored.Finalizers, etcdv1alpha1.EtcdSnapshotFinalizer) {
		t.Errorf("the snapshot should carry its finalizer, got %v", stored.Finalizers)
	}
	claim := snapshotClaimOf(t, h, cluster.Namespace, name+"-data")
	if owner := metav1.GetControllerOf(claim); owner != nil {
		t.Errorf("the claim should not be owned by the snapshot, got controller %+v", owner)
	}
	if claim.Labels[etcdv1alpha1.EtcdClusterLabel] != cluster.Name || claim.Labels[etcdv1alpha1.EtcdMemberLabel] != members[0].Name {
		t.Errorf("the claim should name its cluster and member, got %v", claim.Labels)
	}
	wantSize := resource.MustParse("1Gi")
	if got := claim.Spec.Resources.Requests[corev1.ResourceStorage]; got.Cmp(wantSize) != 0 {
		t.Errorf("the claim should request %s, got %s", wantSize.String(), got.String())
	}
	if claim.Spec.StorageClassName == nil || *claim.Spec.StorageClassName != "fast" {
		t.Errorf("the claim should use storage class fast, got %v", claim.Spec.StorageClassName)
	}

	stored = h.storedSnapshot(snapshot)
	if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseRunning || stored.Status.JobName != name ||
		stored.Status.StartedAt == nil || stored.Status.Location != "" {
		t.Errorf("a snapshot with its Job created should be Running, got %+v", stored.Status)
	}
	job := jobOf(t, h, cluster.Namespace, name)
	if len(job.Spec.Template.Spec.Containers) != 1 {
		t.Fatalf("the Job Pod should have one container, got %d", len(job.Spec.Template.Spec.Containers))
	}
	container := job.Spec.Template.Spec.Containers[0]
	if !hasArg(container.Args, "--output=/backup/snapshot.db") {
		t.Errorf("the PVC Job should write to /backup/snapshot.db, got args %v", container.Args)
	}
	for _, arg := range container.Args {
		for _, forbidden := range []string{"--bucket=", "--key=", "--region=", "--credentials-dir=", "--s3-endpoint="} {
			if strings.HasPrefix(arg, forbidden) {
				t.Errorf("a PVC Job should carry no S3 argument %s, got %v", forbidden, container.Args)
			}
		}
	}
	volumes := map[string]corev1.Volume{}
	for _, volume := range job.Spec.Template.Spec.Volumes {
		volumes[volume.Name] = volume
	}
	if _, ok := volumes["snapshot-credentials"]; ok {
		t.Error("a PVC Job should mount no S3 credentials")
	}
	pvcMount := false
	for _, volume := range job.Spec.Template.Spec.Volumes {
		if volume.PersistentVolumeClaim == nil || volume.PersistentVolumeClaim.ClaimName != name+"-data" {
			continue
		}
		pvcMount = true
		var mount *corev1.VolumeMount
		for i := range container.VolumeMounts {
			if container.VolumeMounts[i].Name == volume.Name {
				mount = &container.VolumeMounts[i]
			}
		}
		if mount == nil || mount.MountPath != "/backup" || mount.ReadOnly {
			t.Errorf("the Job should mount claim %s read-write at /backup, got %+v", name+"-data", mount)
		}
	}
	if !pvcMount {
		t.Errorf("the Job should mount the snapshot claim %s, got volumes %+v", name+"-data", job.Spec.Template.Spec.Volumes)
	}

	// A settled Running pass writes nothing.
	h.counter.writes = 0
	h.reconcileSnapshot(snapshot)
	if h.counter.writes != 0 {
		t.Errorf("a settled Running pass should write nothing, made %d writes", h.counter.writes)
	}

	finishSnapshotJob(t, h, job, `{"sizeBytes": 654321, "revision": 99}`, false)
	h.counter.writes = 0
	result = h.reconcileSnapshot(snapshot)
	if result.RequeueAfter != 0 {
		t.Errorf("a Succeeded snapshot should not requeue, got %v", result.RequeueAfter)
	}
	stored = h.storedSnapshot(snapshot)
	if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseSucceeded || stored.Status.Reason != "" ||
		stored.Status.JobName != name || stored.Status.Location != "pvc://"+name+"-data/snapshot.db" ||
		stored.Status.SizeBytes != 654321 || stored.Status.Revision != 99 {
		t.Errorf("the PVC snapshot should report its success, got %+v", stored.Status)
	}
	if stored.Status.CompletedAt == nil || !stored.Status.CompletedAt.Time.Equal(h.now) {
		t.Errorf("completedAt should be the pass time %v, got %v", h.now, stored.Status.CompletedAt)
	}

	// A settled Succeeded pass writes nothing at all.
	before := h.versionsOf(cluster.Namespace)
	h.counter.writes = 0
	h.reconcileSnapshot(snapshot)
	if h.counter.writes != 0 {
		t.Errorf("a settled Succeeded pass should write nothing, made %d writes", h.counter.writes)
	}
	after := h.versionsOf(cluster.Namespace)
	for key, version := range before {
		if after[key] != version {
			t.Errorf("%s changed resourceVersion from %s to %s on a settled pass", key, version, after[key])
		}
	}
}

// recordedS3Request is one request the fake S3 endpoint saw.
type recordedS3Request struct {
	method, path, authorization, sessionToken string
}

// fakeS3 is an S3-compatible endpoint a prune test points the controller at:
// it records the requests it receives and answers with the status the test
// sets.
type fakeS3 struct {
	server   *httptest.Server
	mu       sync.Mutex
	status   int
	requests []recordedS3Request
}

func newFakeS3(t *testing.T) *fakeS3 {
	t.Helper()
	f := &fakeS3{status: http.StatusOK}
	f.server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.requests = append(f.requests, recordedS3Request{
			method:        r.Method,
			path:          r.URL.EscapedPath(),
			authorization: r.Header.Get("Authorization"),
			sessionToken:  r.Header.Get("X-Amz-Security-Token"),
		})
		status := f.status
		f.mu.Unlock()
		w.WriteHeader(status)
	}))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeS3) setStatus(status int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.status = status
}

func (f *fakeS3) seen() []recordedS3Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.requests)
}

func (f *fakeS3) caPEM() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: f.server.Certificate().Raw})
}

// createPrunableS3Snapshot creates an S3 snapshot whose S3 endpoint has a CA
// of its own, so pruning has to read the CA Secret to reach it.
func createPrunableS3Snapshot(t *testing.T, h *harness, name string, cluster *etcdv1alpha1.EtcdCluster,
	member, endpoint string) *etcdv1alpha1.EtcdSnapshot {
	t.Helper()
	snapshot := &etcdv1alpha1.EtcdSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: cluster.Namespace,
			Labels: map[string]string{
				etcdv1alpha1.EtcdClusterLabel: cluster.Name,
				etcdv1alpha1.EtcdMemberLabel:  member,
			},
		},
		Spec: etcdv1alpha1.EtcdSnapshotSpec{
			Cluster: cluster.Name,
			Member:  member,
			Destination: etcdv1alpha1.EtcdSnapshotDestination{
				S3: &etcdv1alpha1.EtcdS3Snapshot{
					Bucket:            "backups",
					Key:               "etcd/east-0.db",
					Endpoint:          endpoint,
					Region:            "us-east-1",
					CredentialsSecret: corev1.LocalObjectReference{Name: "s3-creds"},
					CACertSecret:      &corev1.LocalObjectReference{Name: "s3-ca"},
				},
			},
		},
	}
	if err := h.client.Create(context.Background(), snapshot); err != nil {
		t.Fatalf("creating EtcdSnapshot %s: %v", name, err)
	}
	return h.storedSnapshot(snapshot)
}

// createSnapshotS3Secrets creates the S3 credentials and CA Secrets a
// prunable snapshot names.
func createSnapshotS3Secrets(t *testing.T, h *harness, namespace string, caPEM []byte) {
	t.Helper()
	for _, secret := range []*corev1.Secret{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "s3-creds", Namespace: namespace},
			Data: map[string][]byte{
				"accessKeyID":     []byte("AKIDEXAMPLE"),
				"secretAccessKey": []byte("SECRETEXAMPLE"),
				"sessionToken":    []byte("SESSIONEXAMPLE"),
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "s3-ca", Namespace: namespace},
			Data:       map[string][]byte{"ca.crt": caPEM},
		},
	} {
		if err := h.client.Create(context.Background(), secret); err != nil {
			t.Fatalf("creating Secret %s: %v", secret.Name, err)
		}
	}
}

// noSecretClient refuses Secret reads through the cached client: the
// snapshot reconciler must read the S3 credentials and CA through PKI.
type noSecretClient struct{ client.Client }

func (c noSecretClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.Secret); ok {
		return fmt.Errorf("Secret %s/%s read through the cached client", key.Namespace, key.Name)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// Deleting an S3 snapshot with the prune annotation deletes the object with
// a SigV4 DELETE, reading the credentials and CA through the direct PKI
// client, and only then releases the finalizer.
func TestSnapshotPruneS3DeletesObject(t *testing.T) {
	h := newHarness(t)
	s3 := newFakeS3(t)
	cluster, members := h.readyCluster("east", 1)
	snapshot := createPrunableS3Snapshot(t, h, objectName(t), cluster, members[0].Name, s3.server.URL)
	h.reconcileSnapshot(snapshot)
	stored := h.storedSnapshot(snapshot)
	if !slices.Contains(stored.Finalizers, etcdv1alpha1.EtcdSnapshotFinalizer) {
		t.Fatalf("the snapshot should carry its finalizer before deletion, got %v", stored.Finalizers)
	}
	createSnapshotS3Secrets(t, h, cluster.Namespace, s3.caPEM())
	stored.Annotations = map[string]string{etcdv1alpha1.EtcdSnapshotPruneAnnotation: "true"}
	if err := h.client.Update(context.Background(), stored); err != nil {
		t.Fatalf("annotating the EtcdSnapshot for prune: %v", err)
	}
	if err := h.client.Delete(context.Background(), stored); err != nil {
		t.Fatalf("deleting the EtcdSnapshot: %v", err)
	}

	options := h.snapshotReconciler.Options
	options.Client = noSecretClient{Client: options.Client}
	options.PKI = h.client
	reconciler := &EtcdSnapshotReconciler{Options: options}
	key := client.ObjectKeyFromObject(snapshot)
	result, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	if err != nil {
		t.Fatalf("reconciling the pruned EtcdSnapshot: %v", err)
	}
	if result.RequeueAfter != 0 {
		t.Errorf("a pruned snapshot should not requeue, got %v", result.RequeueAfter)
	}
	requests := s3.seen()
	if len(requests) != 1 {
		t.Fatalf("pruning should send one S3 DELETE, got %d requests: %+v", len(requests), requests)
	}
	request := requests[0]
	if request.method != http.MethodDelete {
		t.Errorf("prune should send DELETE, got %s", request.method)
	}
	if request.path != "/backups/etcd/east-0.db" {
		t.Errorf("prune should delete /backups/etcd/east-0.db, got %s", request.path)
	}
	if !strings.HasPrefix(request.authorization, "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/") {
		t.Errorf("prune should sign the request with the Secret credentials, got Authorization %q", request.authorization)
	}
	if !strings.Contains(request.authorization, "/us-east-1/s3/aws4_request") {
		t.Errorf("prune should sign for the region of the destination, got Authorization %q", request.authorization)
	}
	if request.sessionToken != "SESSIONEXAMPLE" {
		t.Errorf("prune should sign with the session token, got %q", request.sessionToken)
	}
	remaining := &etcdv1alpha1.EtcdSnapshot{}
	err = h.client.Get(context.Background(), key, remaining)
	if err != nil && !apierrors.IsNotFound(err) {
		t.Fatalf("reading the deleted EtcdSnapshot: %v", err)
	}
	if err == nil && len(remaining.Finalizers) != 0 {
		t.Errorf("the finalizer should have been released after the S3 delete, got %v", remaining.Finalizers)
	}

	// A settled pass on the deleted snapshot writes nothing and sends no
	// further S3 request.
	h.counter.writes = 0
	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("reconciling the deleted EtcdSnapshot: %v", err)
	}
	if h.counter.writes != 0 {
		t.Errorf("reconciling a deleted snapshot should write nothing, made %d writes", h.counter.writes)
	}
	if got := len(s3.seen()); got != 1 {
		t.Errorf("a settled pass should send no further S3 request, saw %d", got)
	}
}

// A failed S3 delete keeps the finalizer on the snapshot and the retry
// deletes the object and releases it.
func TestSnapshotPruneS3FailureKeepsFinalizer(t *testing.T) {
	h := newHarness(t)
	s3 := newFakeS3(t)
	cluster, members := h.readyCluster("east", 1)
	snapshot := createPrunableS3Snapshot(t, h, objectName(t), cluster, members[0].Name, s3.server.URL)
	h.reconcileSnapshot(snapshot)
	stored := h.storedSnapshot(snapshot)
	createSnapshotS3Secrets(t, h, cluster.Namespace, s3.caPEM())
	stored.Annotations = map[string]string{etcdv1alpha1.EtcdSnapshotPruneAnnotation: "true"}
	if err := h.client.Update(context.Background(), stored); err != nil {
		t.Fatalf("annotating the EtcdSnapshot for prune: %v", err)
	}
	if err := h.client.Delete(context.Background(), stored); err != nil {
		t.Fatalf("deleting the EtcdSnapshot: %v", err)
	}

	key := client.ObjectKeyFromObject(snapshot)
	s3.setStatus(http.StatusInternalServerError)
	if _, err := h.snapshotReconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err == nil {
		t.Fatal("a failed S3 delete should return an error")
	}
	remaining := h.storedSnapshot(snapshot)
	if !slices.Contains(remaining.Finalizers, etcdv1alpha1.EtcdSnapshotFinalizer) {
		t.Errorf("the finalizer should stay after a failed S3 delete, got %v", remaining.Finalizers)
	}
	if got := len(s3.seen()); got != 1 {
		t.Errorf("the failed prune should have sent one S3 DELETE, got %d", got)
	}

	s3.setStatus(http.StatusNoContent)
	result := h.reconcileSnapshot(snapshot)
	if result.RequeueAfter != 0 {
		t.Errorf("a pruned snapshot should not requeue, got %v", result.RequeueAfter)
	}
	if got := len(s3.seen()); got != 2 {
		t.Errorf("the retry should send a second S3 DELETE, got %d requests", got)
	}
	err := h.client.Get(context.Background(), key, &etcdv1alpha1.EtcdSnapshot{})
	if !apierrors.IsNotFound(err) {
		t.Errorf("the snapshot should be gone once its data is deleted, got %v", err)
	}
}

// Deleting a PVC snapshot with the prune annotation deletes its claim and
// releases the finalizer only once the claim is gone.
func TestSnapshotPrunePVCDeletesClaimBeforeFinalizer(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, members := h.readyCluster("east", 1)
	name := objectName(t)
	snapshot := createPVCSnapshot(t, h, name, cluster, members[0].Name, "1Gi", "fast")
	h.reconcileSnapshot(snapshot)
	// Hold the claim with a finalizer so it stays until the test releases it,
	// as PVC protection does while a Pod still mounts it.
	claim := snapshotClaimOf(t, h, cluster.Namespace, name+"-data")
	claim.Finalizers = append(claim.Finalizers, "test.crochee.io/hold")
	if err := h.client.Update(ctx, claim); err != nil {
		t.Fatalf("holding the claim: %v", err)
	}
	stored := h.storedSnapshot(snapshot)
	stored.Annotations = map[string]string{etcdv1alpha1.EtcdSnapshotPruneAnnotation: "true"}
	if err := h.client.Update(ctx, stored); err != nil {
		t.Fatalf("annotating the EtcdSnapshot for prune: %v", err)
	}
	if err := h.client.Delete(ctx, stored); err != nil {
		t.Fatalf("deleting the EtcdSnapshot: %v", err)
	}

	result := h.reconcileSnapshot(snapshot)
	if result.RequeueAfter == 0 {
		t.Error("a prune waiting for the claim to go should requeue")
	}
	remaining := h.storedSnapshot(snapshot)
	if !slices.Contains(remaining.Finalizers, etcdv1alpha1.EtcdSnapshotFinalizer) {
		t.Errorf("the finalizer should stay until the claim is gone, got %v", remaining.Finalizers)
	}
	claim = snapshotClaimOf(t, h, cluster.Namespace, name+"-data")
	if claim.DeletionTimestamp.IsZero() {
		t.Error("pruning should delete the claim of the snapshot")
	}

	// Release the claim as PVC protection does when no Pod mounts it.
	claim.Finalizers = nil
	if err := h.client.Update(ctx, claim); err != nil {
		t.Fatalf("releasing the claim: %v", err)
	}
	result = h.reconcileSnapshot(snapshot)
	if result.RequeueAfter != 0 {
		t.Errorf("a pruned snapshot should not requeue once its claim is gone, got %v", result.RequeueAfter)
	}
	err := h.client.Get(ctx, client.ObjectKeyFromObject(snapshot), &etcdv1alpha1.EtcdSnapshot{})
	if !apierrors.IsNotFound(err) {
		t.Errorf("the snapshot should be gone once its claim is gone, got %v", err)
	}
	h.counter.writes = 0
	h.reconcileSnapshot(snapshot)
	if h.counter.writes != 0 {
		t.Errorf("reconciling a deleted snapshot should write nothing, made %d writes", h.counter.writes)
	}
}

// Pruning a snapshot deletes its Job and waits for the Job's Pod to be gone
// before it touches the claim, so a running agent never races the prune and
// a mounted claim can finish terminating.
func TestSnapshotPruneStopsTheJobBeforeDeletingClaim(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, members := h.readyCluster("east", 1)
	name := objectName(t)
	snapshot := createPVCSnapshot(t, h, name, cluster, members[0].Name, "1Gi", "fast")
	h.reconcileSnapshot(snapshot)
	job := jobOf(t, h, cluster.Namespace, name)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      job.Name + "-pod",
			Namespace: cluster.Namespace,
			Labels: map[string]string{
				"job-name":           job.Name,
				batchv1.JobNameLabel: job.Name,
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "snapshot", Image: testSnapshotAgentImage}},
		},
	}
	if err := h.client.Create(ctx, pod); err != nil {
		t.Fatalf("creating the Pod of Job %s: %v", job.Name, err)
	}
	stored := h.storedSnapshot(snapshot)
	stored.Annotations = map[string]string{etcdv1alpha1.EtcdSnapshotPruneAnnotation: "true"}
	if err := h.client.Update(ctx, stored); err != nil {
		t.Fatalf("annotating the EtcdSnapshot for prune: %v", err)
	}
	if err := h.client.Delete(ctx, stored); err != nil {
		t.Fatalf("deleting the EtcdSnapshot: %v", err)
	}

	result := h.reconcileSnapshot(snapshot)
	if result.RequeueAfter == 0 {
		t.Error("a prune waiting for the Job Pod to go should requeue")
	}
	if err := h.client.Get(ctx, client.ObjectKeyFromObject(job), &batchv1.Job{}); !apierrors.IsNotFound(err) {
		t.Errorf("pruning should delete the Job first, got %v", err)
	}
	claim := snapshotClaimOf(t, h, cluster.Namespace, name+"-data")
	if !claim.DeletionTimestamp.IsZero() {
		t.Error("pruning should not touch the claim while the Job Pod still exists")
	}

	// The Pod is gone: the claim is deleted, and releasing it as PVC
	// protection does without the Pod lets the finalizer go.
	if err := h.client.Delete(ctx, pod); err != nil {
		t.Fatalf("deleting the Pod of Job %s: %v", job.Name, err)
	}
	result = h.reconcileSnapshot(snapshot)
	if result.RequeueAfter == 0 {
		t.Error("a prune waiting for the claim to go should requeue")
	}
	claim = snapshotClaimOf(t, h, cluster.Namespace, name+"-data")
	if claim.DeletionTimestamp.IsZero() {
		t.Error("pruning should delete the claim once the Job Pod is gone")
	}
	claim.Finalizers = nil
	if err := h.client.Update(ctx, claim); err != nil {
		t.Fatalf("releasing the claim: %v", err)
	}
	result = h.reconcileSnapshot(snapshot)
	if result.RequeueAfter != 0 {
		t.Errorf("a pruned snapshot should not requeue once its claim is gone, got %v", result.RequeueAfter)
	}
	err := h.client.Get(ctx, client.ObjectKeyFromObject(snapshot), &etcdv1alpha1.EtcdSnapshot{})
	if !apierrors.IsNotFound(err) {
		t.Errorf("the snapshot should be gone once its claim is gone, got %v", err)
	}
}

// Deleting a PVC snapshot without the prune annotation releases the
// finalizer and leaves the claim where it is.
func TestSnapshotDeletionWithoutPruneLeavesClaim(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, members := h.readyCluster("east", 1)
	name := objectName(t)
	snapshot := createPVCSnapshot(t, h, name, cluster, members[0].Name, "1Gi", "fast")
	h.reconcileSnapshot(snapshot)
	stored := h.storedSnapshot(snapshot)
	if err := h.client.Delete(ctx, stored); err != nil {
		t.Fatalf("deleting the EtcdSnapshot: %v", err)
	}
	result := h.reconcileSnapshot(snapshot)
	if result.RequeueAfter != 0 {
		t.Errorf("a released snapshot should not requeue, got %v", result.RequeueAfter)
	}
	err := h.client.Get(ctx, client.ObjectKeyFromObject(snapshot), &etcdv1alpha1.EtcdSnapshot{})
	if !apierrors.IsNotFound(err) {
		t.Errorf("the snapshot should be gone once its finalizer is released, got %v", err)
	}
	claim := snapshotClaimOf(t, h, cluster.Namespace, name+"-data")
	if !claim.DeletionTimestamp.IsZero() {
		t.Errorf("deleting without prune should leave the claim alone, got %+v", claim)
	}
}
