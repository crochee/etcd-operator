package etcd

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// barrierTimeout is how long a read parked at a readBarrier waits for the
// others: a controller with the workers the test asks for gets there in
// well under a second, one without never does.
const barrierTimeout = 10 * time.Second

// readBarrier parks the first Get of each object of a kind until want of them
// are in flight at once, then lets them all through. A controller with fewer
// workers than want never gets there: the barrier gives up after its timeout
// and fails the parked reads, so the test learns how many were in flight
// together instead of waiting for a convergence that cannot come.
type readBarrier struct {
	kind    reflect.Type
	want    int
	timeout time.Duration

	mu       sync.Mutex
	parked   map[string]bool
	together int
	reached  bool
	timer    *time.Timer
	// done is closed once the barrier let its reads through or gave up.
	done chan struct{}
}

func newReadBarrier(kind client.Object, want int, timeout time.Duration) *readBarrier {
	return &readBarrier{
		kind: reflect.TypeOf(kind), want: want, timeout: timeout,
		parked: make(map[string]bool, want), done: make(chan struct{}),
	}
}

// barrierClient is the client of the manager with the barrier in front of
// its Get.
type barrierClient struct {
	client.Client
	barrier *readBarrier
}

// Get reads through the manager's client once the barrier lets a Get of an
// object of its kind through.
func (c barrierClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := c.barrier.wait(ctx, key, obj); err != nil {
		return err
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// wait parks a Get of an object of the kind until want reads are in flight at
// once. A read that arrives once the barrier settled, or a second read of an
// object already parked, goes straight through.
func (b *readBarrier) wait(ctx context.Context, key client.ObjectKey, obj client.Object) error {
	b.mu.Lock()
	if reflect.TypeOf(obj) != b.kind || b.settled() || b.parked[key.Name] {
		b.mu.Unlock()
		return nil
	}
	b.parked[key.Name] = true
	b.together = max(b.together, len(b.parked))
	if len(b.parked) == b.want {
		b.reached = true
		if b.timer != nil {
			b.timer.Stop()
		}
		close(b.done)
		b.mu.Unlock()
		return nil
	}
	if b.timer == nil {
		b.timer = time.AfterFunc(b.timeout, b.giveUp)
	}
	b.mu.Unlock()
	select {
	case <-b.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.reached {
		return fmt.Errorf("%d of %d reads were in flight together", b.together, b.want)
	}
	return nil
}

// giveUp ends the wait of the parked reads: the controller never had want
// reads in flight at once.
func (b *readBarrier) giveUp() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.settled() {
		close(b.done)
	}
}

// settled reports whether the barrier let its reads through or gave up.
func (b *readBarrier) settled() bool {
	select {
	case <-b.done:
		return true
	default:
		return false
	}
}

// requireReached fails the test unless want reads were in flight at once.
func (b *readBarrier) requireReached(t *testing.T) {
	t.Helper()
	select {
	case <-b.done:
	case <-t.Context().Done():
		t.Fatal("the reads never reached the barrier")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.reached {
		t.Fatalf("only %d of %d reads were in flight at once", b.together, b.want)
	}
}

// startManager runs a manager whose cache watches namespace alone (the
// control plane is shared with every other test of the package), with the
// controllers register adds to it, until the test ends. It returns once the
// cache is synced.
func startManager(t *testing.T, namespace string, register func(ctrl.Manager) error) {
	t.Helper()
	mgr, err := ctrl.NewManager(testCfg, ctrl.Options{
		Scheme:  etcdScheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
		Cache:   cache.Options{DefaultNamespaces: map[string]cache.Config{namespace: {}}},
		// The managers of this package register controllers of the same names;
		// a unique controller name only keeps the metrics of one apart.
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
	})
	if err != nil {
		t.Fatalf("creating the manager: %v", err)
	}
	if err := register(mgr); err != nil {
		t.Fatalf("registering the controllers: %v", err)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Start(t.Context()) }()
	t.Cleanup(func() {
		if err := <-stopped; err != nil {
			t.Errorf("stopping the manager: %v", err)
		}
	})
	if !mgr.GetCache().WaitForCacheSync(t.Context()) {
		t.Fatal("the cache of the manager did not sync")
	}
}

// The member controller reconciles as many EtcdMembers at once as
// Options.MaxConcurrentReconciles says, the default when it is left unset.
// The Pods of three members are gone, and the first read of each member waits
// at a barrier until all three are in flight at once: a controller with one
// worker never opens it, and every member's Pod comes back once it opened.
func TestMemberControllerReconcilesMembersInParallel(t *testing.T) {
	for _, tc := range []struct {
		name        string
		concurrency int
	}{
		{"configured", 3},
		{"default", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			cluster, members := h.readyCluster("east", 3)
			for i := range members {
				if err := h.client.Delete(t.Context(), h.pod(&members[i]), client.GracePeriodSeconds(0)); err != nil {
					t.Fatalf("deleting the Pod of EtcdMember %s: %v", members[i].Name, err)
				}
			}
			barrier := newReadBarrier(&etcdv1alpha1.EtcdMember{}, len(members), barrierTimeout)
			options := h.memberReconciler.Options
			startManager(t, cluster.Namespace, func(mgr ctrl.Manager) error {
				reconciler := &EtcdMemberReconciler{Options: options}
				reconciler.Client = barrierClient{Client: mgr.GetClient(), barrier: barrier}
				reconciler.APIReader = mgr.GetAPIReader()
				reconciler.MaxConcurrentReconciles = tc.concurrency
				return reconciler.SetupWithManager(mgr)
			})
			barrier.requireReached(t)
			for i := range members {
				member := &members[i]
				err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, barrierTimeout, true,
					func(ctx context.Context) (bool, error) {
						return h.pod(member) != nil, nil
					})
				if err != nil {
					t.Errorf("the Pod of EtcdMember %s was not started again: %v", member.Name, err)
				}
			}
		})
	}
}

// The snapshot controller reconciles as many EtcdSnapshots at once as
// Options.MaxConcurrentReconciles says, the default (4) when it is left
// unset. The first read of each snapshot waits at a barrier until all of them
// are in flight at once, and each pass then reports its snapshot: the
// earliest runs its Job, the others wait for it.
func TestSnapshotControllerReconcilesSnapshotsInParallel(t *testing.T) {
	for _, tc := range []struct {
		name        string
		concurrency int
		snapshots   int
	}{
		{"configured", 3, 3},
		{"default", 0, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			server, _ := snapshotS3(t)
			cluster, members := h.readyCluster("east", 1)
			var snapshots []*etcdv1alpha1.EtcdSnapshot
			for i := range tc.snapshots {
				name := fmt.Sprintf("%s-%d", objectName(t), i)
				snapshots = append(snapshots, createS3Snapshot(t, h, name, cluster, members[0].Name,
					server.URL, "backups", "etcd/"+name+".db"))
			}
			barrier := newReadBarrier(&etcdv1alpha1.EtcdSnapshot{}, len(snapshots), barrierTimeout)
			options := h.snapshotReconciler.Options
			startManager(t, cluster.Namespace, func(mgr ctrl.Manager) error {
				reconciler := &EtcdSnapshotReconciler{Options: options}
				reconciler.Client = barrierClient{Client: mgr.GetClient(), barrier: barrier}
				reconciler.MaxConcurrentReconciles = tc.concurrency
				return reconciler.SetupWithManager(mgr)
			})
			barrier.requireReached(t)
			err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, barrierTimeout, true,
				func(ctx context.Context) (bool, error) {
					for _, snapshot := range snapshots {
						if h.storedSnapshot(snapshot).Status.Phase == "" {
							return false, nil
						}
					}
					return true, nil
				})
			if err != nil {
				t.Fatalf("the snapshots were not reported: %v", err)
			}
			// Snapshots of one cluster run one at a time, earliest first.
			running := snapshots[0]
			for _, snapshot := range snapshots[1:] {
				if snapshotComesBefore(snapshot, running) {
					running = snapshot
				}
			}
			for _, snapshot := range snapshots {
				stored := h.storedSnapshot(snapshot)
				if snapshot.Name == running.Name {
					job := &batchv1.Job{}
					err := h.client.Get(t.Context(), client.ObjectKeyFromObject(snapshot), job)
					if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseRunning || err != nil {
						t.Errorf("the earliest snapshot should be Running its Job, got phase %q (reading the Job: %v)",
							stored.Status.Phase, err)
					}
					continue
				}
				if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhasePending ||
					stored.Status.Reason != etcdv1alpha1.ReasonSnapshotAnotherRunning {
					t.Errorf("a later snapshot should wait for the earliest as Pending/%s, got %s/%s",
						etcdv1alpha1.ReasonSnapshotAnotherRunning, stored.Status.Phase, stored.Status.Reason)
				}
			}
		})
	}
}

// dialDeadline is what one dial saw of the context it was given: whether it
// had a deadline, and how long was left on it.
type dialDeadline struct {
	bounded bool
	left    time.Duration
}

// dialDeadlines records the context of every dial that got one still alive.
type dialDeadlines struct {
	mu    sync.Mutex
	dials []dialDeadline
}

// record notes the deadline of the context of a dial.
func (d *dialDeadlines) record(ctx context.Context) {
	if ctx.Err() != nil {
		// A context that was over when the dial came says nothing about its
		// deadline: the pass fails and dials again.
		return
	}
	seen := dialDeadline{}
	if deadline, bounded := ctx.Deadline(); bounded {
		seen = dialDeadline{bounded: true, left: time.Until(deadline)}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.dials = append(d.dials, seen)
}

// recorded returns the dials seen so far.
func (d *dialDeadlines) recorded() []dialDeadline {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.dials)
}

// Every pass the cluster controller runs gets a context with a deadline
// Options.ReconciliationTimeout long, the default (5 minutes) when it is left
// unset. The dialer of a pass that reaches etcd sees what is left of it:
// between half and all of the budget, as the dial comes early in the pass.
func TestReconciliationTimeoutBoundsEachPass(t *testing.T) {
	for _, tc := range []struct {
		name   string
		set    time.Duration
		budget time.Duration
	}{
		{"configured", 2 * time.Second, 2 * time.Second},
		{"default", 0, 5 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			cluster, _ := h.readyCluster("east", 1)
			dials := &dialDeadlines{}
			options := h.reconciler.Options
			startManager(t, cluster.Namespace, func(mgr ctrl.Manager) error {
				reconciler := &EtcdClusterReconciler{Options: options}
				reconciler.Client = mgr.GetClient()
				reconciler.APIReader = mgr.GetAPIReader()
				reconciler.Dial = func(ctx context.Context, endpoints []string, identity Identity) (Protocol, error) {
					dials.record(ctx)
					return h.protocol.dial(ctx, endpoints, identity)
				}
				reconciler.ReconciliationTimeout = tc.set
				return reconciler.SetupWithManager(mgr)
			})
			err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, barrierTimeout, true,
				func(ctx context.Context) (bool, error) {
					return len(dials.recorded()) > 0, nil
				})
			if err != nil {
				t.Fatal("no pass of the cluster controller dialed etcd")
			}
			for _, dial := range dials.recorded() {
				switch {
				case !dial.bounded:
					t.Errorf("a dial got a context without a deadline; the pass should be bounded by %s", tc.budget)
				case dial.left <= 0 || dial.left > tc.budget || dial.left < tc.budget/2:
					t.Errorf("a dial should get a context with a deadline between half and all of %s away, got %s left",
						tc.budget, dial.left)
				}
			}
		})
	}
}
