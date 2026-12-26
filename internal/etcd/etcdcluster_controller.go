// What the single reconciler of an EtcdCluster needs in the management
// cluster; `make manifests` turns it into config/rbac/cluster_role.yaml, and
// TestOperatorClusterRoleGrantsTheVerbsTheOperatorUses holds the result to
// the verbs the code issues.
// +kubebuilder:rbac:groups=etcd.crochee.io,resources=etcdclusters,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=etcd.crochee.io,resources=etcdclusters/status,verbs=patch
// +kubebuilder:rbac:groups=etcd.crochee.io,resources=etcdmembers,verbs=get;list;watch;create;delete;patch
// +kubebuilder:rbac:groups=etcd.crochee.io,resources=etcdmembers/status,verbs=patch
// +kubebuilder:rbac:groups=etcd.crochee.io,resources=etcdsnapshots,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;create;delete;patch
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get;create;update
// The shard ring of the replicas: every replica applies the Lease it heartbeats with, the
// informer of the ring lists and watches the Leases, and a replica that stops deletes its own.
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=list;watch;patch;delete
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;patch
// +kubebuilder:rbac:groups=cert-manager.io,resources=issuers,verbs=get;list;watch;create;patch
// +kubebuilder:rbac:groups=cert-manager.io,resources=certificates,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=cert-manager.io,resources=certificates/status,verbs=patch

package etcd

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
	"github.com/crochee/etcd-operator/internal/sharding"
)

const (
	// memberRequeue comes back after a change or while waiting for etcd.
	memberRequeue = 5 * time.Second
	// unreachableRequeueMax is the longest a cluster etcd does not answer
	// waits between two passes: the wait doubles with every unreachable pass
	// in a row and stops there.
	unreachableRequeueMax = 2 * time.Minute
	// defaultSettledRequeue is the default period a settled cluster comes
	// back in when Options.SettledRequeue is left out, each at the slot of
	// its name: the pace the NOSPACE and CORRUPT alarms are probed at too,
	// etcd having no alarm push.
	defaultSettledRequeue = 30 * time.Second
	// retryDelay comes back after a failure nothing the operator does fixes.
	retryDelay = time.Minute

	// defaultMemberReadyTimeout is how long a member may go without
	// answering the etcd protocol before its Pod is recreated.
	defaultMemberReadyTimeout = 5 * time.Minute
	// defaultMaxRecreates is how many Pod recreates a member gets before it
	// is replaced at the same ordinal.
	defaultMaxRecreates = 3
	// defaultMaxConcurrentReconciles is how many objects each of the three
	// controllers reconciles in parallel; one object always reconciles one
	// pass at a time. It is where a creation storm stops being bound by the
	// workers: 1000 clusters of 3 members created at once come up in 86
	// seconds with 16 workers and in 106 with 4 (`make create`), and with 64
	// every pass takes three to nine times as long and runs fail, paced or
	// not (docs/adr/0022-pki-objects-wake-the-pass-waiting-for-them.md,
	// docs/adr/0023-pass-starts-can-be-paced-and-sixteen-workers-stay.md).
	defaultMaxConcurrentReconciles = 16
	// defaultReconciliationTimeout bounds one pass of any of the three
	// controllers: a pass still running when it is over returns an error and
	// is retried through the workqueue. It leaves room for the slowest step a
	// pass waits on, the DELETE of a pruned snapshot's S3 object
	// (s3DeleteTimeout), after everything that leads to it.
	defaultReconciliationTimeout = 5 * time.Minute
	// defaultFormingProtocolTimeout is how long a pass over a cluster etcd
	// has never answered waits for the member list. The seed Pod of such a
	// cluster is still starting, so the wait is spent on a member that is
	// not there, and it holds a worker of the cluster controller for as long
	// as it lasts.
	defaultFormingProtocolTimeout = 2 * time.Second

	// etcdRootUser is the user etcd insists on before authentication can be
	// turned on, holding the root role. It gets no password.
	etcdRootUser = "root"
)

// The events of an EtcdCluster: what the operator did with one of its
// members, an alarm or authentication.
const (
	eventMemberCreated   = "MemberCreated"
	eventMemberAdded     = "MemberAdded"
	eventMemberPromoted  = "MemberPromoted"
	eventMemberRemoved   = "MemberRemoved"
	eventMemberRestarted = "MemberRestarted"
	eventMemberReplaced  = "MemberReplaced"
	eventDataRetained    = "DataRetained"
	eventDataRestored    = "DataRestored"
	eventAuthEnabled     = "AuthEnabled"
	eventReady           = "MembersReady"
	eventAlarmDetected   = "AlarmDetected"
	eventAlarmRemediated = "AlarmRemediated"
	actionMember         = "Member"
	actionAuth           = "Auth"
	actionAlarm          = "Alarm"
	actionCluster        = "EtcdCluster"
)

// Options are what the reconciler needs from its manager and the binary. The
// public controller package fills them from its own options; tests set the
// clock, the protocol dialer and the timeouts.
type Options struct {
	// Client reads and writes the management cluster through the cache of the
	// manager: the EtcdClusters, their EtcdMembers, the Services, the
	// ConfigMaps, the Pods, the claims and the PDBs. The EtcdMembers and the
	// Pods of a cluster are listed through the index on their cluster label
	// that SetupWithManager registers on that cache: a client talking
	// straight to the API server is refused that field selector.
	Client client.Client
	// APIReader reads straight from the API server, outside the cache of the
	// manager. The operator uses it where a cached read does not see an object
	// whose name it must converge or clean up: a collision with an object of
	// another owner, or a Pod whose create raced; for the PKI objects a user
	// owns, which carry no cluster label; and before every irreversible
	// decision on a PKI object, a delete, an adoption or a request to
	// re-issue. Left nil, PKI is read through, and Client when that is left
	// out too.
	APIReader client.Reader
	// PKI reads the PKI objects the operator created and labelled for their
	// EtcdCluster: the Issuers, the Certificates and the Secrets cert-manager
	// issues for them. It writes every PKI object. It may be the client of the
	// manager once its cache is scoped by CacheOptions: the operator's own PKI
	// objects carry the cluster label, and a settled pass then asks the API
	// server for nothing. The PKI objects a user owns are never read through
	// it: see APIReader. A client that talks straight to the API server keeps
	// every read a request, as a host that filters Secrets by another label
	// may want. Left nil, Client is used.
	PKI client.Client
	// Scheme knows the types whose owner references the reconciler sets.
	Scheme *runtime.Scheme
	// Recorder records the events of the EtcdClusters.
	Recorder events.EventRecorder
	// Dial opens the etcd protocol of a cluster as the Identity.
	Dial DialFunc
	// Now is the clock condition times count on and settled slots are placed
	// at; nil takes time.Now.
	Now func() time.Time
	// MemberReadyTimeout is how long a member may stay unanswered before its
	// Pod is recreated. Zero takes defaultMemberReadyTimeout.
	MemberReadyTimeout time.Duration
	// MaxRecreates is how many Pod recreates a member gets before it is
	// replaced. Zero takes defaultMaxRecreates.
	MaxRecreates int32
	// SnapshotAgentImage is the image of the snapshot agent, the operator
	// image itself: required by a cluster with spec.snapshot and by an
	// EtcdSnapshot.
	SnapshotAgentImage string
	// MaxConcurrentReconciles is how many objects each of the three
	// controllers reconciles in parallel: as many EtcdClusters, as many
	// EtcdMembers and as many EtcdSnapshots at once. One object always
	// reconciles one pass at a time. Zero takes the default,
	// defaultMaxConcurrentReconciles.
	MaxConcurrentReconciles int
	// ReconciliationTimeout bounds every pass of the three controllers: a
	// pass still running when it is over returns an error and comes back
	// through the backoff of the workqueue. What a pass kept stays (the
	// progress of an alarm remediation is in status.maintenance), and the
	// next pass carries on from there. Zero takes the default,
	// defaultReconciliationTimeout.
	ReconciliationTimeout time.Duration
	// SettledRequeue is the period a settled object's passes come back in: a
	// Ready cluster, one scaled to zero, one being deleted that another
	// finalizer holds, and a member whose Pod template cannot be rendered.
	// Each comes back at the slot of its name in that period, so a fleet
	// spreads over it and an object keeps its slot across restarts. It is
	// also the pace certificate renewals and Client CA Secrets are noticed
	// at. Zero takes the default, defaultSettledRequeue.
	SettledRequeue time.Duration
	// FormingProtocolTimeout is how long a pass over a cluster etcd has never
	// answered waits for the member list, in place of the ten seconds every
	// other pass gets: the seed Pod is still starting, so the wait is spent
	// on a member that is not there. A pass that waits it comes back through
	// its requeue. Zero takes the default, defaultFormingProtocolTimeout.
	FormingProtocolTimeout time.Duration
	// MaxReconcilesPerSecond is how many passes a second each of the three
	// controllers may start, however many of its objects are waiting: the
	// queue of a controller spaces the starts of its passes, one interval
	// apart, instead of letting every worker take an item at once. It bounds
	// what a burst of events (a fleet created at once, the Secrets
	// cert-manager issues for it) asks of the API server, and what it costs
	// is the time a backlog takes: N objects waiting are first looked at
	// N / MaxReconcilesPerSecond seconds after they were queued. It is not a
	// throughput knob: measured, it does not make more than 16 workers
	// useful (docs/adr/0023-pass-starts-can-be-paced-and-sixteen-workers-stay.md).
	// Zero, the default, starts a pass as soon as a worker is free.
	MaxReconcilesPerSecond int
	// ClientCAs caches the Client CA Secrets of each namespace, listed again
	// at most once per its TTL instead of once per pass: the Secrets of the
	// namespace of the cluster alone, all an operator scoped to namespaces
	// may list, holding a Role in each. A change to a Client CA Secret
	// reaches the trust bundle of its clusters within two settled periods:
	// the list lives one, and a cluster's pass comes once per one.
	// etcd.SetupWithManager always sets it, with the settled requeue as its
	// TTL; it is nil only when the reconcilers are built directly, as the
	// test harness builds them, and every pass then lists the Secrets of the
	// namespace of its cluster.
	ClientCAs *clientCAStore
	// MaxEtcdClients is how many etcd clients the protocol client pool holds
	// open at once when Dial is left nil, leased or idle. A cluster of m
	// members holds m + 1: the client of its pass and one per member, which
	// carries that member's Status and alarms. At the cap the client released
	// longest ago is closed and dialed again, a handshake, on its next pass.
	// Zero takes the default, defaultPoolMaxSize (4096): 1024 three-member
	// clusters.
	MaxEtcdClients int
	// Sharding makes this operator one replica of a sharded one:
	// SetupWithManager registers the heartbeat of its Lease and the ring
	// over the Leases of the Deployment, and the three controllers pass over
	// the objects whose shard key this replica owns alone. An event of an
	// object another replica owns reaches no workqueue, and a request handed
	// over all the same ends at the entry of the pass. Each time the ring
	// changes, the replica takes over the objects that came to be its. Left
	// nil, every replica passes over everything, and the leader election of
	// the manager decides which one is active; a manager that shards needs
	// none, every replica reconciling.
	Sharding *sharding.Config
	// shard is the sharding SetupWithManager set up from Sharding: nil until
	// then, and whenever Sharding is.
	shard *sharding.Sharding
	// takeover hands the controllers the objects the replica comes to own
	// when the ring changes: SetupWithManager sets it up with the sharding.
	takeover *takeover
}

// EtcdClusterReconciler reconciles an EtcdCluster and its EtcdMembers in one
// pass: one workqueue key per cluster serializes every change of that
// cluster, different clusters reconcile in parallel.
type EtcdClusterReconciler struct {
	Options
	// unreachable is the backoff of the clusters etcd stopped answering; its
	// zero value is ready.
	unreachable unreachableBackoff
}

// Reconcile converges the EtcdCluster named in req. It is level-triggered: it
// reads the EtcdCluster and its EtcdMembers, refreshes live state from etcd,
// recomputes everything and writes only what differs. A deleted EtcdCluster
// that is gone is a finished reconcile that forgets the cluster; one whose
// members are orphaned by a cluster that no longer exists has their
// finalizers released.
func (r *EtcdClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if result, admitted := r.admits(sharding.RequestKey(req)); !admitted {
		return result, nil
	}
	var cluster etcdv1alpha1.EtcdCluster
	if err := r.Client.Get(ctx, req.NamespacedName, &cluster); err != nil {
		if apierrors.IsNotFound(err) {
			r.unreachable.forget(req.NamespacedName)
			return ctrl.Result{}, r.releaseOrphanMembers(ctx, req.NamespacedName)
		}
		return ctrl.Result{}, fmt.Errorf("reading EtcdCluster %s: %w", req.NamespacedName, err)
	}
	members, err := r.etcdMembers(ctx, &cluster)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !cluster.DeletionTimestamp.IsZero() {
		return r.reconcileDeletion(ctx, &cluster, members)
	}
	if _, err := ensureFinalizer(ctx, r.Client, &cluster, etcdv1alpha1.EtcdClusterFinalizer); err != nil {
		return ctrl.Result{}, fmt.Errorf("adding the finalizer to EtcdCluster %s: %w", cluster.Name, err)
	}
	status := etcdv1alpha1.EtcdClusterStatus{
		ObservedGeneration: cluster.Generation,
		Endpoints:          EndpointURLs(&cluster, activeMemberNames(members)),
		Phase:              cluster.Status.Phase,
		Version:            cluster.Status.Version,
		AdminSecret:        cluster.Status.AdminSecret,
		ClusterID:          cluster.Status.ClusterID,
		CA:                 cluster.Status.CA.DeepCopy(),
		Maintenance:        cluster.Status.Maintenance.DeepCopy(),
		Members:            slices.Clone(cluster.Status.Members),
		RetainedDataClaim:  cluster.Status.RetainedDataClaim,
	}
	// The template every member is built from is the user's Pod template
	// with what the etcd protocol requires overlaid; each member carries the
	// one its Pod runs in its own spec.
	template, err := EffectiveTemplate(&cluster)
	if err != nil {
		var protected *protectedArgError
		if errors.As(err, &protected) {
			return r.report(ctx, &cluster, status, nil, failed(etcdv1alpha1.ReasonEtcdProtectedFlag, "%v", err))
		}
		return r.report(ctx, &cluster, status, nil, failed(etcdv1alpha1.ReasonEtcdProvisioningFailed, "%v", err))
	}
	if err := validateMemberTemplates(&cluster, members); err != nil {
		return r.report(ctx, &cluster, status, nil, failed(etcdv1alpha1.ReasonEtcdProtectedFlag, "%v", err))
	}
	membership := newMembership(&cluster, members, status.Members)
	membership.formingTimeout = r.formingProtocolTimeout()
	p := &pass{
		r:          r,
		cluster:    &cluster,
		status:     &status,
		membership: membership,
		template:   template,
		block:      upgradeBlockOf(&cluster, template, membership),
		now:        r.now(),
	}
	return p.run(ctx)
}

// unreachableBackoff remembers, per EtcdCluster, how many passes in a row
// its member list did not come back from etcd: the wait of such a pass
// doubles with every one of them, at most unreachableRequeueMax. It is a
// requeue hint only — a Pod event wakes the cluster at once — and its zero
// value is ready to use.
type unreachableBackoff struct {
	mu     sync.Mutex
	misses map[client.ObjectKey]uint
}

// next counts one more unreachable pass of the cluster and returns how long
// that pass waits before it comes back.
func (b *unreachableBackoff) next(key client.ObjectKey) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.misses == nil {
		b.misses = map[client.ObjectKey]uint{}
	}
	b.misses[key]++
	wait := memberRequeue
	// Doubling stops at the cap: every pass after it waits the same.
	for range b.misses[key] - 1 {
		if wait >= unreachableRequeueMax {
			break
		}
		wait *= 2
	}
	return min(wait, unreachableRequeueMax)
}

// forget drops the cluster from the table: etcd answered it again, or it no
// longer exists.
func (b *unreachableBackoff) forget(key client.ObjectKey) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.misses, key)
}

// directReader returns the reader that bypasses the cache of the manager:
// what a user owns, and what an irreversible decision is about to act on,
// are read through it.
func (o *Options) directReader() client.Reader {
	if o.APIReader != nil {
		return o.APIReader
	}
	if o.PKI != nil {
		return o.PKI
	}
	return o.Client
}

// activeMemberNames returns the names of the members that are not on their
// way out.
func activeMemberNames(members []*etcdv1alpha1.EtcdMember) []string {
	names := make([]string, 0, len(members))
	for _, member := range members {
		if member.DeletionTimestamp.IsZero() && !memberRemoved(member) {
			names = append(names, member.Name)
		}
	}
	return names
}

// releaseOrphanMembers releases the finalizer of every EtcdMember of a
// cluster that no longer exists: there is nothing left to remove the member
// from, and the garbage collector takes its Pod and claim.
func (r *EtcdClusterReconciler) releaseOrphanMembers(ctx context.Context, key client.ObjectKey) error {
	var list etcdv1alpha1.EtcdMemberList
	if err := r.Client.List(ctx, &list, client.InNamespace(key.Namespace),
		client.MatchingFields{etcdv1alpha1.EtcdClusterLabel: key.Name}); err != nil {
		return fmt.Errorf("listing the EtcdMembers of a missing EtcdCluster %s: %w", key.Name, err)
	}
	for i := range list.Items {
		member := &list.Items[i]
		if member.DeletionTimestamp.IsZero() {
			continue
		}
		if _, err := releaseFinalizer(ctx, r.Client, member, etcdv1alpha1.EtcdMemberFinalizer); err != nil {
			return fmt.Errorf("removing the finalizer of orphaned EtcdMember %s: %w", member.Name, err)
		}
	}
	return nil
}

// reconcileDeletion handles an EtcdCluster that is going. While another
// finalizer holds the object the cluster keeps serving: a consumer that needs
// the etcd holds a finalizer on it and releases it when done. Once the
// operator's finalizer is the only one left, the members are marked removed
// and deleted with foreground propagation without etcd calls — the etcd
// cluster is going away — the member controller deletes their Pods and claims
// and releases their finalizers, the Secrets of the cluster are deleted and
// the finalizer leaves once no member is left.
func (r *EtcdClusterReconciler) reconcileDeletion(ctx context.Context, cluster *etcdv1alpha1.EtcdCluster,
	members []*etcdv1alpha1.EtcdMember) (ctrl.Result, error) {
	if len(cluster.Finalizers) > 1 {
		return ctrl.Result{RequeueAfter: r.settledWaitFor(cluster.Namespace, cluster.Name)}, nil
	}
	if !slices.Contains(cluster.Finalizers, etcdv1alpha1.EtcdClusterFinalizer) {
		return ctrl.Result{}, nil
	}
	removal := &memberRemoval{client: r.Client}
	for _, member := range members {
		if err := removal.Stop(ctx, removalTargetOfMember(member, nil)); err != nil {
			return ctrl.Result{}, err
		}
	}
	if len(members) > 0 {
		return ctrl.Result{RequeueAfter: memberRequeue}, nil
	}
	// The Secrets cert-manager wrote for the Certificates carry no owner
	// reference by default, so nothing deletes them with the Certificates:
	// they hold the private keys of an etcd cluster that is going, and go
	// here. Only Secrets carrying the cluster's label are the cluster's: a
	// user's Secret that merely shares the name is left alone. Each is read
	// straight from the API server before it goes, whatever the cache holds:
	// a delete is not undone. The write itself goes through PKI like every
	// write.
	for _, suffix := range []string{caSuffix, caRotatingSuffix, adminSuffix} {
		secret := &corev1.Secret{}
		key := client.ObjectKey{Namespace: cluster.Namespace, Name: cluster.Name + suffix}
		switch err := r.directReader().Get(ctx, key, secret); {
		case apierrors.IsNotFound(err):
			continue
		case err != nil:
			return ctrl.Result{}, fmt.Errorf("reading the Secret %s of EtcdCluster %s: %w", key, cluster.Name, err)
		case secret.Labels[etcdv1alpha1.EtcdClusterLabel] != cluster.Name:
			continue
		}
		if err := r.PKI.Delete(ctx, secret); err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, fmt.Errorf("deleting the Secret %s of EtcdCluster %s: %w", secret.Name, cluster.Name, err)
		}
	}
	if _, err := releaseFinalizer(ctx, r.Client, cluster, etcdv1alpha1.EtcdClusterFinalizer); err != nil {
		return ctrl.Result{}, fmt.Errorf("removing the finalizer of EtcdCluster %s: %w", cluster.Name, err)
	}
	return ctrl.Result{}, nil
}

// etcdMembers lists the EtcdMembers of the cluster, by ordinal ascending:
// the ones the operator created for it and the ones a user created by hand
// for it, which carry its label.
func (r *EtcdClusterReconciler) etcdMembers(ctx context.Context, cluster *etcdv1alpha1.EtcdCluster) ([]*etcdv1alpha1.EtcdMember, error) {
	var list etcdv1alpha1.EtcdMemberList
	if err := r.Client.List(ctx, &list, client.InNamespace(cluster.Namespace),
		client.MatchingFields{etcdv1alpha1.EtcdClusterLabel: cluster.Name}); err != nil {
		return nil, fmt.Errorf("listing the EtcdMembers of EtcdCluster %s: %w", cluster.Name, err)
	}
	members := make([]*etcdv1alpha1.EtcdMember, 0, len(list.Items))
	for i := range list.Items {
		members = append(members, &list.Items[i])
	}
	slices.SortFunc(members, func(a, b *etcdv1alpha1.EtcdMember) int {
		aOrd, aOK := ordinalOf(a.Name)
		bOrd, bOK := ordinalOf(b.Name)
		if aOK != bOK {
			return compareBool(aOK, bOK)
		}
		if aOrd != bOrd {
			return aOrd - bOrd
		}
		return strings.Compare(a.Name, b.Name)
	})
	return members, nil
}

func compareBool(a, b bool) int {
	switch {
	case a == b:
		return 0
	case a:
		return -1
	default:
		return 1
	}
}

// stageKind says what a Stage is: the zero value passes to the next Step,
// and every non-zero kind ends the pass. Status writing, Warning events and
// the unreachable backoff read the kind, never the reason string or wait.
type stageKind uint8

const (
	// stageProgress is work under way, naming it; it comes back in
	// memberRequeue. The zero stageKind is the zero Stage: go on to the next
	// Step.
	stageProgress stageKind = iota + 1
	// stageRefused stopped before a removal or a restart that would leave
	// fewer voters answering than a majority.
	stageRefused
	// stageFailed stopped for a reason only a user fixes.
	stageFailed
	// stageReady is a settled pass.
	stageReady
	// stageScaledToZero is a cluster scaled to zero.
	stageScaledToZero
)

// stage is what a pass found: the kind it reports as, the phase it writes,
// the reason and the message Ready gets, and how long the next pass waits. A
// Stage and an error never travel together: an error ends the pass alone.
type stage struct {
	kind    stageKind
	phase   etcdv1alpha1.EtcdClusterPhase
	reason  string
	message string
	requeue time.Duration
}

// newStage is the one builder of a non-zero Stage; the zero Stage is the
// zero value and passes to the next Step.
func newStage(kind stageKind, phase etcdv1alpha1.EtcdClusterPhase, reason, message string, requeue time.Duration) stage {
	return stage{kind: kind, phase: phase, reason: reason, message: message, requeue: requeue}
}

// passed reports whether the Step passed to the next one: the zero Stage.
func (s stage) passed() bool {
	return s == (stage{})
}

// ownRequeue reports whether the Stage carries a wait of its own rather than
// the default memberRequeue an unreachable pass backs off from: a settled or
// scaled-to-zero cluster waits its slot in the settled requeue, and a failure
// a user fixes waits retryDelay.
func (s stage) ownRequeue() bool {
	switch s.kind {
	case stageFailed, stageReady, stageScaledToZero:
		return true
	default:
		return false
	}
}

// progressing is a pass with work under way, naming it, that comes back in
// memberRequeue.
func progressing(reason, format string, args ...any) stage {
	return newStage(stageProgress, etcdv1alpha1.EtcdClusterPhaseProvisioning, reason,
		fmt.Sprintf(format, args...), memberRequeue)
}

// refused is a pass that stopped before a removal or a restart that would
// leave fewer voters answering than a majority.
func refused(format string, args ...any) stage {
	return newStage(stageRefused, etcdv1alpha1.EtcdClusterPhaseProvisioning,
		etcdv1alpha1.ReasonEtcdQuorumWouldBreak, fmt.Sprintf(format, args...), memberRequeue)
}

// failed is a pass that stopped for a reason only a user fixes.
func failed(reason, format string, args ...any) stage {
	return newStage(stageFailed, etcdv1alpha1.EtcdClusterPhaseFailed, reason,
		fmt.Sprintf(format, args...), retryDelay)
}

// readyStage is a settled pass: the cluster is Ready and comes back at its
// slot in the settled requeue.
func (r *EtcdClusterReconciler) readyStage(cluster *etcdv1alpha1.EtcdCluster, format string, args ...any) stage {
	return newStage(stageReady, etcdv1alpha1.EtcdClusterPhaseReady, etcdv1alpha1.ReasonEtcdMembersReady,
		fmt.Sprintf(format, args...), r.settledWaitFor(cluster.Namespace, cluster.Name))
}

// stopped reports a pass that ended over an error of the cluster's objects:
// one no retry fixes is a condition, an error is for what a retry may fix.
func (r *EtcdClusterReconciler) stopped(ctx context.Context, cluster *etcdv1alpha1.EtcdCluster,
	status etcdv1alpha1.EtcdClusterStatus, block *upgradeBlock, err error) (ctrl.Result, error) {
	var foreign *foreignError
	var fatal *permanentError
	switch {
	case errors.As(err, &foreign):
		return r.report(ctx, cluster, status, block, failed(etcdv1alpha1.ReasonEtcdObjectConflict, "%v", err))
	case errors.As(err, &fatal):
		return r.report(ctx, cluster, status, block, failed(etcdv1alpha1.ReasonEtcdProvisioningFailed, "%v", err))
	}
	return ctrl.Result{}, fmt.Errorf("provisioning EtcdCluster %s: %w", cluster.Name, err)
}

// report writes the status of the EtcdCluster once, when it differs from
// what is stored, and records what turned: Ready becoming True, a condition
// becoming False for good or a quorum refusal, and an upgrade becoming
// blocked.
func (r *EtcdClusterReconciler) report(ctx context.Context, cluster *etcdv1alpha1.EtcdCluster,
	status etcdv1alpha1.EtcdClusterStatus, block *upgradeBlock, s stage) (ctrl.Result, error) {
	status.Phase = s.phase
	status.Conditions = conditions(status, s.kind, s.reason, s.message, cluster.Generation, metav1.NewTime(r.now()), block)
	preserveConditionTransitionTimes(status.Conditions, cluster.Status.Conditions)
	if apiequality.Semantic.DeepEqual(cluster.Status, status) {
		return ctrl.Result{RequeueAfter: s.requeue}, nil
	}
	base := cluster.DeepCopy()
	cluster.Status = status
	if err := r.Client.Status().Patch(ctx, cluster, client.MergeFrom(base)); err != nil {
		return ctrl.Result{}, fmt.Errorf("reporting the status of EtcdCluster %s: %w", cluster.Name, err)
	}
	stored := meta.FindStatusCondition(base.Status.Conditions, etcdv1alpha1.ConditionReady)
	ready := meta.FindStatusCondition(status.Conditions, etcdv1alpha1.ConditionReady)
	if ready.Status == metav1.ConditionTrue && (stored == nil || stored.Status != metav1.ConditionTrue) {
		r.Recorder.Eventf(cluster, nil, corev1.EventTypeNormal, eventReady, actionCluster, "%s", s.message)
	}
	if (s.kind == stageFailed || s.kind == stageRefused) &&
		(stored == nil || stored.Reason != s.reason || stored.Message != s.message) {
		r.Recorder.Eventf(cluster, nil, corev1.EventTypeWarning, s.reason, actionCluster, "%s", s.message)
	}
	blocked := meta.FindStatusCondition(status.Conditions, etcdv1alpha1.ConditionUpgradeBlocked)
	storedBlock := meta.FindStatusCondition(base.Status.Conditions, etcdv1alpha1.ConditionUpgradeBlocked)
	if blocked != nil && blocked.Status == metav1.ConditionTrue &&
		(storedBlock == nil || storedBlock.Status != metav1.ConditionTrue || storedBlock.Message != blocked.Message) {
		r.Recorder.Eventf(cluster, nil, corev1.EventTypeWarning, etcdv1alpha1.ReasonVersionIncompatible, actionCluster, "%s", blocked.Message)
	}
	return ctrl.Result{RequeueAfter: s.requeue}, nil
}

// conditions returns the conditions of an EtcdCluster for a pass: Ready says
// what the stage says; QuorumAtRisk says whether a removal or a restart was
// refused, or whether fewer voters answer than a majority of them;
// UpgradeBlocked says whether the etcd version the cluster's Pod template
// asks for cannot be rolled out to its members; CARotated says where a CA
// rotation is.
func conditions(status etcdv1alpha1.EtcdClusterStatus, kind stageKind, reason, message string, generation int64, now metav1.Time,
	block *upgradeBlock) []metav1.Condition {
	ready := metav1.Condition{
		Type:               etcdv1alpha1.ConditionReady,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: generation,
		LastTransitionTime: now,
		Status:             metav1.ConditionFalse,
	}
	if kind == stageReady {
		ready.Status = metav1.ConditionTrue
	}
	voters, answering := tally(statusVoters(status))
	quorum := metav1.Condition{
		Type:               etcdv1alpha1.ConditionQuorumAtRisk,
		Reason:             etcdv1alpha1.ReasonEtcdQuorumIntact,
		Status:             metav1.ConditionFalse,
		ObservedGeneration: generation,
		LastTransitionTime: now,
	}
	switch {
	case kind == stageRefused:
		quorum.Status, quorum.Reason, quorum.Message = metav1.ConditionTrue, etcdv1alpha1.ReasonEtcdQuorumWouldBreak, message
	case voters == 0:
		quorum.Message = "no member has a vote yet"
	case answering <= voters/2:
		quorum.Status, quorum.Reason = metav1.ConditionTrue, etcdv1alpha1.ReasonEtcdQuorumAtRisk
		quorum.Message = fmt.Sprintf("%d of %d voters answer the etcd protocol: fewer than a majority", answering, voters)
	default:
		quorum.Message = fmt.Sprintf("%d of %d voters answer the etcd protocol", answering, voters)
	}
	upgrade := metav1.Condition{
		Type:               etcdv1alpha1.ConditionUpgradeBlocked,
		Reason:             etcdv1alpha1.ReasonVersionsCompatible,
		Message:            "the Pod template the cluster asks for names an etcd version its members can be rolled to",
		Status:             metav1.ConditionFalse,
		ObservedGeneration: generation,
		LastTransitionTime: now,
	}
	if block != nil {
		upgrade.Status, upgrade.Reason, upgrade.Message = metav1.ConditionTrue, etcdv1alpha1.ReasonVersionIncompatible, block.message()
	}
	return []metav1.Condition{ready, quorum, upgrade, etcdCARotatedCondition(status, generation, now)}
}

// statusVoters turns the voters the status reports into the protocol's
// members, for the arithmetic of quorum.
func statusVoters(status etcdv1alpha1.EtcdClusterStatus) []Member {
	voters := make([]Member, 0, len(status.Members))
	for _, member := range status.Members {
		if member.State != etcdv1alpha1.EtcdMemberVoter {
			continue
		}
		voters = append(voters, Member{Name: member.Name, Ready: member.Ready})
	}
	return voters
}

// preserveConditionTransitionTimes keeps the stored LastTransitionTime of a
// condition whose Status is unchanged.
func preserveConditionTransitionTimes(desired []metav1.Condition, stored []metav1.Condition) {
	for i := range desired {
		if existing := meta.FindStatusCondition(stored, desired[i].Type); existing != nil && existing.Status == desired[i].Status {
			desired[i].LastTransitionTime = existing.LastTransitionTime
		}
	}
}

func (r *EtcdClusterReconciler) now() time.Time {
	return r.clock()
}

func (r *EtcdClusterReconciler) memberReadyTimeout() time.Duration {
	if r.MemberReadyTimeout > 0 {
		return r.MemberReadyTimeout
	}
	return defaultMemberReadyTimeout
}

func (r *EtcdClusterReconciler) maxRecreates() int32 {
	if r.MaxRecreates > 0 {
		return r.MaxRecreates
	}
	return defaultMaxRecreates
}

// settledRequeue returns how long a settled pass comes back after.
func (o *Options) settledRequeue() time.Duration {
	if o.SettledRequeue > 0 {
		return o.SettledRequeue
	}
	return defaultSettledRequeue
}

// formingProtocolTimeout returns how long a pass over a cluster etcd has
// never answered waits for the member list.
func (o *Options) formingProtocolTimeout() time.Duration {
	if o.FormingProtocolTimeout > 0 {
		return o.FormingProtocolTimeout
	}
	return defaultFormingProtocolTimeout
}

// controllerOptions is what the three controllers ask of controller-runtime:
// the same concurrency and the same bound on a pass for each, an option left
// unset taking its default.
func (o *Options) controllerOptions() controller.Options {
	options := controller.Options{
		MaxConcurrentReconciles: o.MaxConcurrentReconciles,
		ReconciliationTimeout:   o.ReconciliationTimeout,
	}
	if options.MaxConcurrentReconciles <= 0 {
		options.MaxConcurrentReconciles = defaultMaxConcurrentReconciles
	}
	if options.ReconciliationTimeout <= 0 {
		options.ReconciliationTimeout = defaultReconciliationTimeout
	}
	if o.MaxReconcilesPerSecond > 0 {
		options.NewQueue = pacedNewQueue(o.MaxReconcilesPerSecond)
	}
	return options
}

// SetupWithManager registers the reconciler with its watches: the
// EtcdClusters, their EtcdMembers (mapped by the cluster label), the Pods
// and claims of the members (mapped by the cluster label), and the PKI
// objects of the cluster itself (mapped by the cluster label), so that a
// pass waiting for cert-manager to issue its certificates is woken by them
// instead of by its requeue. Sharded (Options.Sharding), every source is
// filtered besides, and the objects that come to be this replica's when the
// ring changes are enqueued (Options.sharded). Different clusters reconcile
// in parallel, Options.MaxConcurrentReconciles at a time; one cluster
// reconciles one pass at a time, each pass bounded by
// Options.ReconciliationTimeout. It also
// indexes the EtcdMembers and the Pods of the cache by
// etcdv1alpha1.EtcdClusterLabel, here and nowhere else:
// this reconciler is the only one that lists them by it, and the cache
// refuses the same index twice. Recording an index never waits on the cache,
// so context.Background() is all the call needs.
func (r *EtcdClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	for _, kind := range []client.Object{&etcdv1alpha1.EtcdMember{}, &corev1.Pod{}} {
		if err := mgr.GetFieldIndexer().IndexField(context.Background(), kind, etcdv1alpha1.EtcdClusterLabel,
			clusterLabelIndexValue); err != nil {
			return fmt.Errorf("indexing the %Ts by the %s label: %w", kind, etcdv1alpha1.EtcdClusterLabel, err)
		}
	}
	labelled := predicate.NewPredicateFuncs(belongsToAnEtcdCluster)
	controllers := ctrl.NewControllerManagedBy(mgr).
		For(&etcdv1alpha1.EtcdCluster{}, builder.WithPredicates(statusOnlyUpdatesIgnored())).
		Watches(&etcdv1alpha1.EtcdMember{}, handler.EnqueueRequestsFromMapFunc(clusterOfMember),
			builder.WithPredicates(statusOnlyUpdatesIgnored())).
		Owns(&policyv1.PodDisruptionBudget{}, builder.WithPredicates(statusOnlyUpdatesIgnored())).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(clusterOfLabel),
			builder.WithPredicates(predicate.And(labelled, clusterPodUpdates()))).
		Watches(&corev1.PersistentVolumeClaim{}, handler.EnqueueRequestsFromMapFunc(clusterOfLabel),
			builder.WithPredicates(predicate.And(labelled, statusOnlyUpdatesIgnored()))).
		Watches(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(clusterOfLabel),
			builder.WithPredicates(clusterPKIUpdates())).
		Watches(&certmanagerv1.Certificate{}, handler.EnqueueRequestsFromMapFunc(clusterOfLabel),
			builder.WithPredicates(clusterPKIUpdates())).
		WithOptions(r.controllerOptions())
	// Every source maps its object to the EtcdCluster, and the shard key of
	// each is that cluster's: the EtcdCluster under its own name, whatever it
	// carries, and everything of it the other sources carry under its label.
	return r.sharded(controllers, clusters).Complete(r)
}

// clusterLabelIndexValue is the bucket of an object in the indexes the
// cluster reconciler keeps on the cache of its manager, the EtcdMembers and
// the Pods: the EtcdCluster its cluster label names. An object without the
// label is in no bucket.
func clusterLabelIndexValue(object client.Object) []string {
	name := object.GetLabels()[etcdv1alpha1.EtcdClusterLabel]
	if name == "" {
		return nil
	}
	return []string{name}
}

// belongsToAnEtcdCluster reports whether an object is one of an EtcdCluster:
// the Pods and claims of the cluster carry its label.
func belongsToAnEtcdCluster(object client.Object) bool {
	return object.GetLabels()[etcdv1alpha1.EtcdClusterLabel] != ""
}

// clusterOfLabel maps an object to the EtcdCluster its label names.
func clusterOfLabel(_ context.Context, object client.Object) []ctrl.Request {
	if !belongsToAnEtcdCluster(object) {
		return nil
	}
	return []ctrl.Request{{NamespacedName: client.ObjectKey{Namespace: object.GetNamespace(), Name: object.GetLabels()[etcdv1alpha1.EtcdClusterLabel]}}}
}

// clusterOfMember maps an EtcdMember to the EtcdCluster its label names: the
// members a pass reads. A member a user created by hand carries no
// controller owner, so no owner reference maps it to its cluster: without
// this the cluster would learn of it only at its next requeue.
func clusterOfMember(_ context.Context, object client.Object) []ctrl.Request {
	member, ok := object.(*etcdv1alpha1.EtcdMember)
	if !ok {
		return nil
	}
	name := member.Labels[etcdv1alpha1.EtcdClusterLabel]
	if name == "" {
		return nil
	}
	return []ctrl.Request{{NamespacedName: client.ObjectKey{Namespace: member.Namespace, Name: name}}}
}
