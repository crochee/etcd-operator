// What the EtcdSnapshot reconciler needs in the management cluster; `make
// manifests` turns it into config/rbac/cluster_role.yaml, and
// TestClusterRoleGrantsWhatTheOperatorNeeds holds the result to the verbs the
// code issues.
// +kubebuilder:rbac:groups=etcd.crochee.io,resources=etcdsnapshots,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=etcd.crochee.io,resources=etcdsnapshots/status,verbs=patch
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;patch;delete

package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
	"github.com/crochee/etcd-operator/internal/sharding"
	snapshotagent "github.com/crochee/etcd-operator/internal/snapshot"
)

const (
	// snapshotContainerName is the container of a snapshot Job that runs the
	// snapshot-save agent.
	snapshotContainerName = "snapshot"
	// snapshotAdminDir is where the snapshot Job mounts the admin Secret of
	// the cluster, and snapshotCACertDir where it mounts the trust bundle.
	snapshotAdminDir  = certificatesDir + "/admin"
	snapshotCACertDir = certificatesDir + "/ca"
	// snapshotJobUser is the non-root user of the operator image the snapshot
	// Job runs.
	snapshotJobUser = 65532
	// snapshotDataVolume is the claim volume of a Job that writes to a PVC,
	// mounted read-write at snapshotOutputDir; snapshotOutputFile is the
	// snapshot inside it.
	snapshotDataVolume = "snapshot-data"
	snapshotOutputDir  = "/backup"
	snapshotOutputFile = "snapshot.db"
	snapshotOutputPath = snapshotOutputDir + "/" + snapshotOutputFile

	// snapshotJobTimeout is how long the snapshot-save agent may run; it
	// matches the default timeout of the snapshot-save subcommand and is
	// passed to it explicitly so the Job and the agent agree.
	snapshotJobTimeout = 30 * time.Minute
	// snapshotJobDeadline bounds the whole Job: the agent's timeout plus time
	// for the kubelet to stop the Pod and the Job controller to report it.
	snapshotJobDeadline = snapshotJobTimeout + 5*time.Minute
	// s3DeleteTimeout bounds one DELETE of a pruned snapshot's S3 object.
	s3DeleteTimeout = 2 * time.Minute

	// The events of an EtcdSnapshot.
	eventSnapshotSucceeded = "SnapshotSucceeded"
	eventSnapshotFailed    = "SnapshotFailed"
	actionSnapshot         = "EtcdSnapshot"

	// snapshotClusterField is the field the EtcdSnapshots of one EtcdCluster
	// are listed by. It is a selectable field of the CRD, so the API server
	// answers a field selector on it, and SetupWithManager indexes it in the
	// cache of the manager: a client reading the cache and one talking
	// straight to the API server take the same selector.
	snapshotClusterField = "spec.cluster"
)

// EtcdSnapshotReconciler reconciles an EtcdSnapshot: one Job per snapshot
// runs the snapshot-save agent to read the snapshot from the member and write
// it to the destination, and the reconciler reports the Job's outcome in the
// status of the EtcdSnapshot. It is the only writer of that status.
type EtcdSnapshotReconciler struct {
	Options
}

// SetupWithManager registers the snapshot reconciler: each EtcdSnapshot and
// the Job it owns. The claim of a snapshot has no owner reference on purpose
// so its data outlives the snapshot, so it is not watched; pruning comes
// back on its own requeue while the claim is still there. Sharded
// (Options.Sharding), both sources are filtered besides: the event of a
// snapshot of a shard another replica owns enqueues nothing, and the
// snapshots that come to be this replica's when the ring changes are
// enqueued. Snapshots reconcile in parallel,
// Options.MaxConcurrentReconciles at a time, one pass per snapshot at a
// time, each pass bounded by Options.ReconciliationTimeout.
// It also indexes the EtcdSnapshots of the cache by snapshotClusterField,
// here and nowhere else: the cache refuses the same index twice, and the
// backup schedule of the EtcdCluster reconciler lists the snapshots through
// the same client. Recording the index never waits on the cache, so
// context.Background() is all the call needs.
func (r *EtcdSnapshotReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &etcdv1alpha1.EtcdSnapshot{},
		snapshotClusterField, func(object client.Object) []string {
			return []string{object.(*etcdv1alpha1.EtcdSnapshot).Spec.Cluster}
		}); err != nil {
		return fmt.Errorf("indexing the EtcdSnapshots by %s: %w", snapshotClusterField, err)
	}
	controllers := ctrl.NewControllerManagedBy(mgr).
		For(&etcdv1alpha1.EtcdSnapshot{}, builder.WithPredicates(statusOnlyUpdatesIgnored())).
		Owns(&batchv1.Job{}).
		WithOptions(r.controllerOptions())
	if r.shard != nil {
		// An EtcdSnapshot is placed under its own name, whatever cluster it
		// is of, and so is its Job, named after it: one key serves both
		// sources, and each keeps its own predicate.
		controllers = controllers.WithEventFilter(r.shard.Predicate(snapshotShardKey))
		controllers = controllers.WatchesRawSource(r.takeover.source(r.takeover.snapshots, snapshotShardKey))
	}
	return controllers.Complete(r)
}

// errSnapshotForeignObject marks a Job or claim named after an EtcdSnapshot
// that belongs to something else: the snapshot cannot proceed and fails for
// good instead of retrying the conflict.
var errSnapshotForeignObject = errors.New("foreign object")

// Reconcile converges the EtcdSnapshot named in req. It re-reads the object,
// checks that its member is there and Ready and that no earlier snapshot of
// the same cluster is in flight, then converges the Job that takes the
// snapshot and maps the Job's state to Running, Succeeded or Failed. The
// status is written at most once per pass, and only when it differs.
func (r *EtcdSnapshotReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if result, admitted := r.admits(sharding.RequestKey(req)); !admitted {
		return result, nil
	}
	var snap etcdv1alpha1.EtcdSnapshot
	if err := r.Client.Get(ctx, req.NamespacedName, &snap); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("reading EtcdSnapshot %s: %w", req.NamespacedName, err)
	}
	if !snap.DeletionTimestamp.IsZero() {
		if !slices.Contains(snap.Finalizers, etcdv1alpha1.EtcdSnapshotFinalizer) {
			return ctrl.Result{}, nil
		}
		if snap.Annotations[etcdv1alpha1.EtcdSnapshotPruneAnnotation] == "true" {
			stopped, err := r.stopSnapshotJob(ctx, &snap)
			if err != nil {
				return ctrl.Result{}, fmt.Errorf("stopping the Job of EtcdSnapshot %s: %w", snap.Name, err)
			}
			if !stopped {
				return ctrl.Result{RequeueAfter: memberRequeue}, nil
			}
			gone, err := r.pruneSnapshotData(ctx, &snap)
			if err != nil {
				return ctrl.Result{}, fmt.Errorf("pruning the data of EtcdSnapshot %s: %w", snap.Name, err)
			}
			if !gone {
				return ctrl.Result{RequeueAfter: memberRequeue}, nil
			}
		}
		// Deleting an EtcdSnapshot by hand leaves the data where it is: only
		// the finalizer of the snapshot goes, and S3 or the claim is never
		// touched.
		if _, err := releaseFinalizer(ctx, r.Client, &snap, etcdv1alpha1.EtcdSnapshotFinalizer); err != nil {
			return ctrl.Result{}, fmt.Errorf("removing the finalizer of EtcdSnapshot %s: %w", snap.Name, err)
		}
		return ctrl.Result{}, nil
	}
	switch snap.Status.Phase {
	case etcdv1alpha1.EtcdSnapshotPhaseSucceeded, etcdv1alpha1.EtcdSnapshotPhaseFailed:
		// Terminal: the operator never retries a finished snapshot.
		return ctrl.Result{}, nil
	}

	var cluster etcdv1alpha1.EtcdCluster
	err := r.Client.Get(ctx, client.ObjectKey{Namespace: snap.Namespace, Name: snap.Spec.Cluster}, &cluster)
	if apierrors.IsNotFound(err) {
		return r.failSnapshot(ctx, &snap, etcdv1alpha1.ReasonSnapshotMemberUnavailable,
			fmt.Sprintf("EtcdCluster %s does not exist", snap.Spec.Cluster))
	}
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("reading EtcdCluster %s of EtcdSnapshot %s: %w", snap.Spec.Cluster, snap.Name, err)
	}
	var member etcdv1alpha1.EtcdMember
	err = r.Client.Get(ctx, client.ObjectKey{Namespace: snap.Namespace, Name: snap.Spec.Member}, &member)
	if apierrors.IsNotFound(err) {
		return r.failSnapshot(ctx, &snap, etcdv1alpha1.ReasonSnapshotMemberUnavailable,
			fmt.Sprintf("member %s does not exist in EtcdCluster %s", snap.Spec.Member, snap.Spec.Cluster))
	}
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("reading EtcdMember %s of EtcdSnapshot %s: %w", snap.Spec.Member, snap.Name, err)
	}
	switch {
	case member.Labels[etcdv1alpha1.EtcdClusterLabel] != snap.Spec.Cluster:
		return r.failSnapshot(ctx, &snap, etcdv1alpha1.ReasonSnapshotMemberUnavailable,
			fmt.Sprintf("member %s does not belong to EtcdCluster %s", snap.Spec.Member, snap.Spec.Cluster))
	case !member.DeletionTimestamp.IsZero():
		return r.failSnapshot(ctx, &snap, etcdv1alpha1.ReasonSnapshotMemberUnavailable,
			fmt.Sprintf("member %s is being removed", snap.Spec.Member))
	case !member.Status.Ready:
		return r.pendingSnapshot(ctx, &snap, etcdv1alpha1.ReasonSnapshotMemberNotReady,
			fmt.Sprintf("member %s is not Ready", snap.Spec.Member))
	}

	blocker, err := r.earlierSnapshot(ctx, &snap)
	if err != nil {
		return ctrl.Result{}, err
	}
	if blocker != nil {
		phase := blocker.Status.Phase
		if phase == "" {
			phase = etcdv1alpha1.EtcdSnapshotPhasePending
		}
		return r.pendingSnapshot(ctx, &snap, etcdv1alpha1.ReasonSnapshotAnotherRunning,
			fmt.Sprintf("EtcdSnapshot %s of EtcdCluster %s is %s", blocker.Name, snap.Spec.Cluster, phase))
	}

	if _, err := ensureFinalizer(ctx, r.Client, &snap, etcdv1alpha1.EtcdSnapshotFinalizer); err != nil {
		return ctrl.Result{}, fmt.Errorf("adding the finalizer to EtcdSnapshot %s: %w", snap.Name, err)
	}
	if r.SnapshotAgentImage == "" {
		return r.failSnapshot(ctx, &snap, etcdv1alpha1.ReasonSnapshotAgentImageMissing,
			"the operator was started without the snapshot agent image")
	}
	if snap.Spec.Destination.PVC != nil {
		if _, err := r.ensureClaim(ctx, &snap); err != nil {
			if errors.Is(err, errSnapshotForeignObject) {
				return r.failSnapshot(ctx, &snap, etcdv1alpha1.ReasonSnapshotForeignObject, err.Error())
			}
			return ctrl.Result{}, err
		}
	}
	job, err := r.convergeJob(ctx, &snap, &cluster)
	if err != nil {
		if errors.Is(err, errSnapshotForeignObject) {
			return r.failSnapshot(ctx, &snap, etcdv1alpha1.ReasonSnapshotForeignObject, err.Error())
		}
		return ctrl.Result{}, err
	}
	status, requeue, err := r.snapshotStatus(ctx, &snap, job)
	if err != nil {
		return ctrl.Result{}, err
	}
	if _, err := r.reportSnapshot(ctx, &snap, status); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: requeue}, nil
}

func (r *EtcdSnapshotReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now().UTC()
	}
	return time.Now().UTC()
}

// pendingSnapshot reports a snapshot that waits, and comes back after
// memberRequeue.
func (r *EtcdSnapshotReconciler) pendingSnapshot(ctx context.Context, snap *etcdv1alpha1.EtcdSnapshot,
	reason, message string) (ctrl.Result, error) {
	status := snap.Status
	status.Phase = etcdv1alpha1.EtcdSnapshotPhasePending
	status.Reason = reason
	status.Message = message
	if _, err := r.reportSnapshot(ctx, snap, status); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: memberRequeue}, nil
}

// failSnapshot reports a snapshot that failed for good: it comes back never.
func (r *EtcdSnapshotReconciler) failSnapshot(ctx context.Context, snap *etcdv1alpha1.EtcdSnapshot,
	reason, message string) (ctrl.Result, error) {
	status := snap.Status
	status.Phase = etcdv1alpha1.EtcdSnapshotPhaseFailed
	status.Reason = reason
	status.Message = message
	completed := metav1.NewTime(r.now())
	status.CompletedAt = &completed
	if _, err := r.reportSnapshot(ctx, snap, status); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// reportSnapshot patches the status of snap when it differs from status.
func (r *EtcdSnapshotReconciler) reportSnapshot(ctx context.Context, snap *etcdv1alpha1.EtcdSnapshot,
	status etcdv1alpha1.EtcdSnapshotStatus) (bool, error) {
	if apiequality.Semantic.DeepEqual(snap.Status, status) {
		return false, nil
	}
	base := snap.DeepCopy()
	snap.Status = status
	if err := r.Client.Status().Patch(ctx, snap, client.MergeFrom(base)); err != nil {
		return false, fmt.Errorf("reporting the status of EtcdSnapshot %s: %w", snap.Name, err)
	}
	// Record terminal transitions once, so the snapshot is diagnosable from
	// kubectl describe even after the Job is gone.
	if base.Status.Phase != status.Phase {
		switch status.Phase {
		case etcdv1alpha1.EtcdSnapshotPhaseSucceeded:
			r.Recorder.Eventf(snap, nil, corev1.EventTypeNormal, eventSnapshotSucceeded, actionSnapshot,
				"snapshot of %s/%s stored at %s", snap.Spec.Cluster, snap.Spec.Member, status.Location)
		case etcdv1alpha1.EtcdSnapshotPhaseFailed:
			r.Recorder.Eventf(snap, nil, corev1.EventTypeWarning, eventSnapshotFailed, actionSnapshot,
				"%s: %s", status.Reason, status.Message)
		}
	}
	return true, nil
}

// earlierSnapshot returns the earliest EtcdSnapshot of the same cluster that
// is not finished and was created before snap, ordered by creation time and
// then by name, or nil when none is in the way.
func (r *EtcdSnapshotReconciler) earlierSnapshot(ctx context.Context,
	snap *etcdv1alpha1.EtcdSnapshot) (*etcdv1alpha1.EtcdSnapshot, error) {
	var list etcdv1alpha1.EtcdSnapshotList
	if err := r.Client.List(ctx, &list, client.InNamespace(snap.Namespace),
		client.MatchingFields{snapshotClusterField: snap.Spec.Cluster}); err != nil {
		return nil, fmt.Errorf("listing the EtcdSnapshots of EtcdCluster %s: %w", snap.Spec.Cluster, err)
	}
	var blocker *etcdv1alpha1.EtcdSnapshot
	for i := range list.Items {
		other := &list.Items[i]
		if other.Name == snap.Name || !other.DeletionTimestamp.IsZero() {
			continue
		}
		if snapshotFinished(other) {
			continue
		}
		if !snapshotComesBefore(other, snap) {
			continue
		}
		if blocker == nil || snapshotComesBefore(other, blocker) {
			blocker = other
		}
	}
	return blocker, nil
}

// snapshotComesBefore reports whether a is ordered before b: by creation
// time, then by name.
func snapshotComesBefore(a, b *etcdv1alpha1.EtcdSnapshot) bool {
	if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		return a.CreationTimestamp.Before(&b.CreationTimestamp)
	}
	return a.Name < b.Name
}

// convergeJob returns the Job that takes the snapshot, creating it when it is
// not there yet. An existing Job is the snapshot's only when its controller
// owner and labels are the snapshot's.
func (r *EtcdSnapshotReconciler) convergeJob(ctx context.Context, snap *etcdv1alpha1.EtcdSnapshot,
	cluster *etcdv1alpha1.EtcdCluster) (*batchv1.Job, error) {
	desired, err := SnapshotJob(snap, cluster, r.SnapshotAgentImage, r.Scheme)
	if err != nil {
		return nil, err
	}
	stored := &batchv1.Job{}
	err = r.Client.Get(ctx, client.ObjectKeyFromObject(desired), stored)
	if err == nil {
		return ownedJob(snap, stored)
	}
	if !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("reading the Job of EtcdSnapshot %s: %w", snap.Name, err)
	}
	if err := r.Client.Create(ctx, desired); err == nil {
		return desired, nil
	} else if !apierrors.IsAlreadyExists(err) {
		return nil, fmt.Errorf("creating the Job of EtcdSnapshot %s: %w", snap.Name, err)
	}
	// The Job cache is scoped to snapshot-labelled Jobs: a collision outside
	// it is read directly so ownership is checked on the stored object.
	if err := r.directReader().Get(ctx, client.ObjectKeyFromObject(desired), stored); err != nil {
		return nil, fmt.Errorf("reading the Job of EtcdSnapshot %s: %w", snap.Name, err)
	}
	return ownedJob(snap, stored)
}

// snapshotJobLabels are the labels of the Job and the Pod of a snapshot:
// no cluster label, because the member headless Services select on it and
// would add the snapshot Pod to the etcd endpoints.
func snapshotJobLabels(snap *etcdv1alpha1.EtcdSnapshot) map[string]string {
	return map[string]string{
		etcdv1alpha1.EtcdMemberLabel:   snap.Spec.Member,
		etcdv1alpha1.EtcdSnapshotLabel: snapshotLabelValue(snap.Name),
	}
}

func ownedJob(snap *etcdv1alpha1.EtcdSnapshot, job *batchv1.Job) (*batchv1.Job, error) {
	controller := metav1.GetControllerOf(job)
	if controller == nil || controller.UID != snap.UID ||
		job.Labels[etcdv1alpha1.EtcdSnapshotLabel] != snapshotLabelValue(snap.Name) ||
		job.Labels[etcdv1alpha1.EtcdMemberLabel] != snap.Spec.Member {
		return nil, fmt.Errorf("%w: job %s/%s exists and is not owned by EtcdSnapshot %s",
			errSnapshotForeignObject, job.Namespace, job.Name, snap.Name)
	}
	return job, nil
}

// ensureClaim returns the claim that holds the snapshot, creating it when it
// is not there yet. It does not wait for the claim to be Bound: with a
// WaitForFirstConsumer storage class the claim binds only when the Job's Pod
// schedules, so the Job must exist first. An existing claim belongs to the
// snapshot only when its labels are the snapshot's.
func (r *EtcdSnapshotReconciler) ensureClaim(ctx context.Context,
	snap *etcdv1alpha1.EtcdSnapshot) (*corev1.PersistentVolumeClaim, error) {
	desired, err := SnapshotClaim(snap)
	if err != nil {
		return nil, err
	}
	stored := &corev1.PersistentVolumeClaim{}
	err = r.Client.Get(ctx, client.ObjectKeyFromObject(desired), stored)
	if apierrors.IsNotFound(err) {
		createErr := r.Client.Create(ctx, desired)
		switch {
		case createErr == nil:
			return desired, nil
		case !apierrors.IsAlreadyExists(createErr):
			return nil, fmt.Errorf("creating the claim of EtcdSnapshot %s: %w", snap.Name, createErr)
		}
		// The claim cache is scoped to cluster-labelled claims: a collision
		// outside it is read directly so ownership is checked on the stored
		// object.
		if err := r.directReader().Get(ctx, client.ObjectKeyFromObject(desired), stored); err != nil {
			return nil, fmt.Errorf("reading the claim of EtcdSnapshot %s: %w", snap.Name, err)
		}
	} else if err != nil {
		return nil, fmt.Errorf("reading the claim of EtcdSnapshot %s: %w", snap.Name, err)
	}
	if err := ownedClaim(snap, stored); err != nil {
		return nil, err
	}
	return stored, nil
}

// ownedClaim refuses a claim named after the snapshot that does not carry
// the snapshot's labels, or that another controller owns.
func ownedClaim(snap *etcdv1alpha1.EtcdSnapshot, claim *corev1.PersistentVolumeClaim) error {
	if controller := metav1.GetControllerOf(claim); controller != nil && controller.UID != snap.UID {
		return fmt.Errorf("%w: claim %s/%s exists and is controlled by %s %s, not by this EtcdSnapshot",
			errSnapshotForeignObject, claim.Namespace, claim.Name, controller.Kind, controller.Name)
	}
	if claim.Labels[etcdv1alpha1.EtcdClusterLabel] != snap.Spec.Cluster ||
		claim.Labels[etcdv1alpha1.EtcdMemberLabel] != snap.Spec.Member ||
		claim.Labels[etcdv1alpha1.EtcdSnapshotLabel] != snapshotLabelValue(snap.Name) {
		return fmt.Errorf("%w: claim %s/%s exists and is not owned by EtcdSnapshot %s",
			errSnapshotForeignObject, claim.Namespace, claim.Name, snap.Name)
	}
	return nil
}

// stopSnapshotJob deletes the Job of a snapshot being pruned and reports
// whether it and its Pods are gone. Pruning must not race an agent that is
// still writing: an in-flight streaming PUT would leave an orphan object,
// and a claim a Pod still mounts cannot finish deleting.
func (r *EtcdSnapshotReconciler) stopSnapshotJob(ctx context.Context, snap *etcdv1alpha1.EtcdSnapshot) (bool, error) {
	jobName := snapshotJobName(snap.Name)
	job := &batchv1.Job{}
	err := r.Client.Get(ctx, client.ObjectKey{Namespace: snap.Namespace, Name: jobName}, job)
	switch {
	case apierrors.IsNotFound(err):
	case err != nil:
		return false, fmt.Errorf("reading the Job of EtcdSnapshot %s: %w", snap.Name, err)
	default:
		if _, ownErr := ownedJob(snap, job); ownErr != nil {
			if errors.Is(ownErr, errSnapshotForeignObject) {
				// Another object's Job: leave it alone and prune the data.
				return true, nil
			}
			return false, ownErr
		}
		if job.DeletionTimestamp.IsZero() {
			propagation := client.PropagationPolicy(metav1.DeletePropagationBackground)
			if err := r.Client.Delete(ctx, job, propagation); err != nil && !apierrors.IsNotFound(err) {
				return false, fmt.Errorf("deleting the Job %s of EtcdSnapshot %s: %w", jobName, snap.Name, err)
			}
		}
	}
	pods := &corev1.PodList{}
	if err := r.Client.List(ctx, pods, client.InNamespace(snap.Namespace),
		client.MatchingLabels{batchv1.JobNameLabel: jobName}); err != nil {
		return false, fmt.Errorf("listing the Pods of EtcdSnapshot %s: %w", snap.Name, err)
	}
	return len(pods.Items) == 0, nil
}

// pruneSnapshotData deletes the data of a snapshot that is being deleted with
// the prune annotation: its S3 object or its claim. It reports false while
// cleanup is left, so the caller keeps the finalizer and comes back.
func (r *EtcdSnapshotReconciler) pruneSnapshotData(ctx context.Context,
	snap *etcdv1alpha1.EtcdSnapshot) (bool, error) {
	switch {
	case snap.Spec.Destination.PVC != nil:
		return r.deleteSnapshotClaim(ctx, snap)
	case snap.Spec.Destination.S3 != nil:
		if err := r.deleteSnapshotObject(ctx, snap); err != nil {
			return false, err
		}
		return true, nil
	default:
		return true, nil
	}
}

// deleteSnapshotObject deletes the S3 object of snap.
func (r *EtcdSnapshotReconciler) deleteSnapshotObject(ctx context.Context, snap *etcdv1alpha1.EtcdSnapshot) error {
	s3 := snap.Spec.Destination.S3
	region := s3.Region
	if region == "" {
		region = "us-east-1"
	}
	// The credentials and the CA are the user's own Secrets: they carry no
	// cluster label, sit in no cache scoped by it, and are read straight from
	// the API server.
	credentials := &corev1.Secret{}
	key := client.ObjectKey{Namespace: snap.Namespace, Name: s3.CredentialsSecret.Name}
	if err := r.directReader().Get(ctx, key, credentials); err != nil {
		return fmt.Errorf("reading the credentials Secret %s of EtcdSnapshot %s: %w", key, snap.Name, err)
	}
	accessKeyID := strings.TrimSpace(string(credentials.Data["accessKeyID"]))
	secretAccessKey := strings.TrimSpace(string(credentials.Data["secretAccessKey"]))
	if accessKeyID == "" || secretAccessKey == "" {
		return fmt.Errorf("the credentials Secret %s of EtcdSnapshot %s holds no accessKeyID or secretAccessKey", key, snap.Name)
	}
	var caCert []byte
	if s3.CACertSecret != nil {
		caSecret := &corev1.Secret{}
		caKey := client.ObjectKey{Namespace: snap.Namespace, Name: s3.CACertSecret.Name}
		if err := r.directReader().Get(ctx, caKey, caSecret); err != nil {
			return fmt.Errorf("reading the S3 CA Secret %s of EtcdSnapshot %s: %w", caKey, snap.Name, err)
		}
		caCert = caSecret.Data["ca.crt"]
	}
	cfg := snapshotagent.S3Config{
		Bucket:          s3.Bucket,
		Key:             s3.Key,
		Endpoint:        s3.Endpoint,
		Region:          region,
		AccessKeyID:     accessKeyID,
		SecretAccessKey: secretAccessKey,
		SessionToken:    strings.TrimSpace(string(credentials.Data["sessionToken"])),
	}
	deleteCtx, cancel := context.WithTimeout(ctx, s3DeleteTimeout)
	defer cancel()
	if err := snapshotagent.Delete(deleteCtx, cfg, caCert); err != nil {
		return fmt.Errorf("deleting the S3 object %s/%s of EtcdSnapshot %s: %w", s3.Bucket, s3.Key, snap.Name, err)
	}
	return nil
}

// deleteSnapshotClaim deletes the claim that holds the snapshot, and reports
// whether it is gone.
func (r *EtcdSnapshotReconciler) deleteSnapshotClaim(ctx context.Context,
	snap *etcdv1alpha1.EtcdSnapshot) (bool, error) {
	claim := &corev1.PersistentVolumeClaim{}
	err := r.Client.Get(ctx, client.ObjectKey{Namespace: snap.Namespace, Name: SnapshotClaimName(snap.Name)}, claim)
	switch {
	case apierrors.IsNotFound(err):
		return true, nil
	case err != nil:
		return false, fmt.Errorf("reading the claim of EtcdSnapshot %s: %w", snap.Name, err)
	}
	if err := ownedClaim(snap, claim); err != nil {
		return false, err
	}
	if claim.DeletionTimestamp.IsZero() {
		if err := r.Client.Delete(ctx, claim); err != nil && !apierrors.IsNotFound(err) {
			return false, fmt.Errorf("deleting the claim of EtcdSnapshot %s: %w", snap.Name, err)
		}
	}
	return false, nil
}

// snapshotStatus maps the state of job to the status of the snapshot. When
// the Job succeeded, the size and revision come from the termination message
// of its Pod; until that Pod reports them the snapshot stays Running.
func (r *EtcdSnapshotReconciler) snapshotStatus(ctx context.Context, snap *etcdv1alpha1.EtcdSnapshot,
	job *batchv1.Job) (etcdv1alpha1.EtcdSnapshotStatus, time.Duration, error) {
	status := snap.Status
	status.JobName = job.Name
	status.StartedAt = snapshotStartedAt(job, snap, r.now())
	switch {
	case jobFinished(job, batchv1.JobComplete) || job.Status.Succeeded > 0:
		message, err := r.terminationMessage(ctx, job)
		if err != nil {
			return status, 0, err
		}
		if message == "" {
			status.Phase = etcdv1alpha1.EtcdSnapshotPhaseRunning
			status.Reason, status.Message = "", ""
			return status, memberRequeue, nil
		}
		var result snapshotagent.Result
		if err := json.Unmarshal([]byte(message), &result); err != nil {
			status.Phase = etcdv1alpha1.EtcdSnapshotPhaseFailed
			status.Reason = etcdv1alpha1.ReasonSnapshotInvalidResult
			status.Message = fmt.Sprintf("the termination message of Job %s is not a snapshot result: %v", job.Name, err)
			completed := metav1.NewTime(r.now())
			status.CompletedAt = &completed
			return status, 0, nil
		}
		status.Phase = etcdv1alpha1.EtcdSnapshotPhaseSucceeded
		status.Reason, status.Message = "", ""
		switch {
		case snap.Spec.Destination.S3 != nil:
			s3 := snap.Spec.Destination.S3
			status.Location = "s3://" + s3.Bucket + "/" + s3.Key
		case snap.Spec.Destination.PVC != nil:
			status.Location = "pvc://" + SnapshotClaimName(snap.Name) + "/" + snapshotOutputFile
		}
		status.SizeBytes, status.Revision = result.SizeBytes, result.Revision
		completed := metav1.NewTime(r.now())
		status.CompletedAt = &completed
		return status, 0, nil
	case jobFinished(job, batchv1.JobFailed) || job.Status.Failed > 0:
		status.Phase = etcdv1alpha1.EtcdSnapshotPhaseFailed
		status.Reason = etcdv1alpha1.ReasonSnapshotJobFailed
		status.Message = fmt.Sprintf("the snapshot Job %s failed", job.Name)
		if condition := jobCondition(job, batchv1.JobFailed); condition != nil && condition.Message != "" {
			status.Message = fmt.Sprintf("the snapshot Job %s failed: %s", job.Name, condition.Message)
		}
		completed := metav1.NewTime(r.now())
		status.CompletedAt = &completed
		return status, 0, nil
	default:
		status.Phase = etcdv1alpha1.EtcdSnapshotPhaseRunning
		status.Reason, status.Message = "", ""
		return status, memberRequeue, nil
	}
}

// snapshotStartedAt returns when the Job started, falling back to the start
// time already reported and then to now, so a settled pass keeps the same
// time.
func snapshotStartedAt(job *batchv1.Job, snap *etcdv1alpha1.EtcdSnapshot, now time.Time) *metav1.Time {
	if job.Status.StartTime != nil {
		started := *job.Status.StartTime
		return &started
	}
	if snap.Status.StartedAt != nil {
		started := *snap.Status.StartedAt
		return &started
	}
	started := metav1.NewTime(now)
	return &started
}

func jobCondition(job *batchv1.Job, conditionType batchv1.JobConditionType) *batchv1.JobCondition {
	for i := range job.Status.Conditions {
		if job.Status.Conditions[i].Type == conditionType {
			return &job.Status.Conditions[i]
		}
	}
	return nil
}

func jobFinished(job *batchv1.Job, conditionType batchv1.JobConditionType) bool {
	condition := jobCondition(job, conditionType)
	return condition != nil && condition.Status == corev1.ConditionTrue
}

// terminationMessage returns the termination message of the Pod of job, empty
// when no Pod or no terminated container reports one yet.
func (r *EtcdSnapshotReconciler) terminationMessage(ctx context.Context, job *batchv1.Job) (string, error) {
	pod, err := r.jobPod(ctx, job)
	if err != nil || pod == nil {
		return "", err
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == snapshotContainerName && status.State.Terminated != nil {
			return status.State.Terminated.Message, nil
		}
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.State.Terminated != nil && status.State.Terminated.Message != "" {
			return status.State.Terminated.Message, nil
		}
	}
	return "", nil
}

// jobPod returns a Pod of job: the one labelled with the Job's name.
func (r *EtcdSnapshotReconciler) jobPod(ctx context.Context, job *batchv1.Job) (*corev1.Pod, error) {
	for _, label := range []string{"job-name", batchv1.JobNameLabel} {
		var pods corev1.PodList
		if err := r.Client.List(ctx, &pods, client.InNamespace(job.Namespace),
			client.MatchingLabels{label: job.Name}); err != nil {
			return nil, fmt.Errorf("listing the Pods of Job %s: %w", job.Name, err)
		}
		if len(pods.Items) == 0 {
			continue
		}
		slices.SortFunc(pods.Items, func(a, b corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
		return &pods.Items[0], nil
	}
	return nil, nil
}

// SnapshotJob returns the Job that takes snap: one non-root container
// running the snapshot-save agent of image, mounting the admin Secret of the
// cluster, its trust bundle and the destination of the snapshot: the S3
// credentials, or the claim that holds the file. It retries never: a failed
// snapshot is failed for good.
func SnapshotJob(snap *etcdv1alpha1.EtcdSnapshot, cluster *etcdv1alpha1.EtcdCluster,
	image string, scheme *runtime.Scheme) (*batchv1.Job, error) {
	args := []string{
		"--endpoint=" + ClientURL(cluster, snap.Spec.Member),
		"--ca-cert=" + snapshotCACertDir + "/ca.crt",
		"--client-cert=" + snapshotAdminDir + "/tls.crt",
		"--client-key=" + snapshotAdminDir + "/tls.key",
		"--timeout=" + snapshotJobTimeout.String(),
	}
	volumes := certificateVolumes(cluster)
	mounts := snapshotCertificateMounts()
	switch {
	case snap.Spec.Destination.S3 != nil:
		s3 := snap.Spec.Destination.S3
		region := s3.Region
		if region == "" {
			region = "us-east-1"
		}
		args = append(args,
			"--bucket="+s3.Bucket,
			"--key="+s3.Key,
			"--region="+region,
			"--credentials-dir="+snapshotCredentialsDir,
		)
		volumes = append(volumes, corev1.Volume{
			Name: snapshotCredentialsVolume,
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{SecretName: s3.CredentialsSecret.Name},
			},
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name: snapshotCredentialsVolume, MountPath: snapshotCredentialsDir, ReadOnly: true,
		})
		if s3.Endpoint != "" {
			args = append(args, "--s3-endpoint="+s3.Endpoint)
		}
		if s3.CACertSecret != nil {
			args = append(args, "--s3-ca-cert="+snapshotCADir+"/ca.crt")
			volumes = append(volumes, corev1.Volume{
				Name: snapshotCAVolume,
				VolumeSource: corev1.VolumeSource{
					Secret: &corev1.SecretVolumeSource{SecretName: s3.CACertSecret.Name},
				},
			})
			mounts = append(mounts, corev1.VolumeMount{
				Name: snapshotCAVolume, MountPath: snapshotCADir, ReadOnly: true,
			})
		}
	case snap.Spec.Destination.PVC != nil:
		args = append(args, "--output="+snapshotOutputPath)
		volumes = append(volumes, corev1.Volume{
			Name: snapshotDataVolume,
			VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
					ClaimName: SnapshotClaimName(snap.Name),
				},
			},
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name: snapshotDataVolume, MountPath: snapshotOutputDir,
		})
	default:
		return nil, fmt.Errorf("etcd snapshot %s has no destination", snap.Name)
	}
	labels := snapshotJobLabels(snap)
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      snapshotJobName(snap.Name),
			Namespace: snap.Namespace,
			Labels:    labels,
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:          ptr.To(int32(0)),
			ActiveDeadlineSeconds: ptr.To(int64(snapshotJobDeadline / time.Second)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: labels,
				},
				Spec: corev1.PodSpec{
					RestartPolicy:                corev1.RestartPolicyNever,
					AutomountServiceAccountToken: ptr.To(false),
					SecurityContext: &corev1.PodSecurityContext{
						RunAsNonRoot:   ptr.To(true),
						RunAsUser:      ptr.To(int64(snapshotJobUser)),
						SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
					},
					Volumes: volumes,
					Containers: []corev1.Container{{
						Name:    snapshotContainerName,
						Image:   image,
						Command: []string{"/etcd-operator", "snapshot-save"},
						Args:    args,
						SecurityContext: &corev1.SecurityContext{
							RunAsNonRoot:             ptr.To(true),
							AllowPrivilegeEscalation: ptr.To(false),
							Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
							ReadOnlyRootFilesystem:   ptr.To(true),
						},
						VolumeMounts: mounts,
					}},
				},
			},
		},
	}
	if err := own(snap, job, scheme); err != nil {
		return nil, fmt.Errorf("the snapshot Job %s: %w", job.Name, err)
	}
	return job, nil
}

// SnapshotClaim returns the claim that holds the snapshot: <snapshot>-data,
// of the size and storage class of the PVC destination. The EtcdSnapshot is
// not its controller: deleting the snapshot without the prune annotation
// keeps the data. The labels name the snapshot that created it.
func SnapshotClaim(snap *etcdv1alpha1.EtcdSnapshot) (*corev1.PersistentVolumeClaim, error) {
	destination := snap.Spec.Destination.PVC
	if destination == nil {
		return nil, fmt.Errorf("etcd snapshot %s has no PVC destination", snap.Name)
	}
	claim := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      SnapshotClaimName(snap.Name),
			Namespace: snap.Namespace,
			Labels: map[string]string{
				etcdv1alpha1.EtcdClusterLabel:  snap.Spec.Cluster,
				etcdv1alpha1.EtcdMemberLabel:   snap.Spec.Member,
				etcdv1alpha1.EtcdSnapshotLabel: snapshotLabelValue(snap.Name),
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: destination.Size.DeepCopy()},
			},
		},
	}
	if destination.StorageClassName != nil {
		claim.Spec.StorageClassName = ptr.To(*destination.StorageClassName)
	}
	return claim, nil
}

// snapshotCertificateMounts is where the snapshot agent finds the admin
// certificate and the trust bundle of the cluster.
func snapshotCertificateMounts() []corev1.VolumeMount {
	return []corev1.VolumeMount{
		{Name: "admin", MountPath: snapshotAdminDir, ReadOnly: true},
		{Name: "ca", MountPath: snapshotCACertDir, ReadOnly: true},
	}
}
