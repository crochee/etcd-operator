// Package sharding spreads the objects of the operator over the replicas of
// its Deployment. Every replica renews a Lease of its own; a consistent hash
// ring over the replicas whose Leases are alive says which of them owns each
// shard key, and a replica reconciles only what it owns.
package sharding

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	coordinationv1apply "k8s.io/client-go/applyconfigurations/coordination/v1"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	// fieldManager is the name a replica applies its Lease under.
	fieldManager = "etcd-operator-sharding"

	// expiryCheckInterval is how often the ring is computed again when no
	// Lease changed: a replica that died without deleting its Lease leaves
	// the ring at most this long after its Lease ran out.
	expiryCheckInterval = time.Second

	// releaseTimeout bounds the deletion of the Lease of a replica that stops.
	releaseTimeout = 5 * time.Second
)

// Sharding is the sharding as one replica sees it: which shard keys the
// replica owns, whether it knows the ring yet, and when the ring changed.
type Sharding struct {
	cfg    Config
	client client.Client
	leases cache.Cache

	// ring is the ring as it was last computed, and nil until then; ready
	// reports whether there was one.
	ring    atomic.Pointer[ring]
	ready   atomic.Bool
	changed chan struct{}
	// dirty says the Leases the cache holds changed since the ring was computed.
	dirty chan struct{}
}

// Setup registers on mgr what makes this replica one of the ring: the
// heartbeat that renews its Lease, and a watch of the Leases of the lease
// namespace that recomputes the ring. Both run on every replica, whatever the
// leader election of the manager says. It returns the Sharding to ask about
// ownership; the ring is known once Ready reports so. The metrics of the
// sharding are registered on the metrics registry of the manager, once per
// process.
func Setup(mgr ctrl.Manager, cfg Config) (*Sharding, error) {
	cfg, err := cfg.resolve()
	if err != nil {
		return nil, err
	}
	if err := registerMetrics(); err != nil {
		return nil, err
	}
	// A cache apart from the one of the manager: only the Leases of the lease
	// namespace that carry the label, whatever the cache of the manager is
	// scoped to.
	leases, err := cache.New(mgr.GetConfig(), cache.Options{
		HTTPClient: mgr.GetHTTPClient(),
		Scheme:     mgr.GetScheme(),
		Mapper:     mgr.GetRESTMapper(),
		DefaultNamespaces: map[string]cache.Config{
			cfg.LeaseNamespace: {LabelSelector: labels.Set{LeaseLabel: "true"}.AsSelector()},
		},
	})
	if err != nil {
		return nil, err
	}
	s := &Sharding{
		cfg:     cfg,
		client:  mgr.GetClient(),
		leases:  leases,
		changed: make(chan struct{}, 1),
		dirty:   make(chan struct{}, 1),
	}
	if err := mgr.Add(s); err != nil {
		return nil, err
	}
	return s, nil
}

// Owns reports whether this replica owns the shard key. It is false until the
// ring was computed once, and for every key while no Lease of the ring is
// alive, this replica's own included.
func (s *Sharding) Owns(key string) bool {
	r := s.ring.Load()
	return r != nil && r.owns(key)
}

// Ready reports whether the ring was computed from the Leases of the
// namespace at least once. Until then it would hold this replica alone, and
// every cluster would look like this replica's.
func (s *Sharding) Ready() bool {
	return s.ready.Load()
}

// Members returns the replicas of the ring, by pod name and sorted; nil
// until Ready.
func (s *Sharding) Members() []string {
	if r := s.ring.Load(); r != nil {
		return slices.Clone(r.members)
	}
	return nil
}

// Changed returns the channel that receives once whenever the members of the
// ring change, the first ring included. Changes that come faster than they
// are read are one signal.
func (s *Sharding) Changed() <-chan struct{} {
	return s.changed
}

// TookOver records a shard takeover of this replica that handed count objects
// of the kind to their controller: the counter of what the takeovers handed
// over adds count, and the gauge of what this replica owns says count for the
// kind, until the next takeover.
func (s *Sharding) TookOver(kind string, count int) {
	takeoverObjects.WithLabelValues(kind).Add(float64(count))
	ownedObjects.WithLabelValues(kind).Set(float64(count))
}

// RecordTakeoverDuration records how long one shard takeover took: the
// histogram of the seconds the takeovers of this replica took.
func (s *Sharding) RecordTakeoverDuration(d time.Duration) {
	takeoverDuration.Observe(d.Seconds())
}

// Start is the sharding on the manager: it watches the Leases of the ring,
// renews the Lease of this replica, and deletes it when the context ends.
func (s *Sharding) Start(ctx context.Context) error {
	informer, err := s.leases.GetInformer(ctx, &coordinationv1.Lease{})
	if err != nil {
		return fmt.Errorf("the informer of the shard Leases: %w", err)
	}
	if _, err := informer.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc:    func(any) { mark(s.dirty) },
		UpdateFunc: func(any, any) { mark(s.dirty) },
		DeleteFunc: func(any) { mark(s.dirty) },
	}); err != nil {
		return fmt.Errorf("watching the shard Leases: %w", err)
	}
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		// The cache returns nil once the context ends; this is its only start.
		_ = s.leases.Start(ctx)
	}()
	if !s.leases.WaitForCacheSync(ctx) {
		<-ended
		return nil
	}
	// The Lease of this replica goes out before the first ring, so the others
	// see this replica as early as they can.
	s.beat(ctx)
	s.recompute(ctx)
	heartbeat := time.NewTicker(s.cfg.HeartbeatInterval)
	defer heartbeat.Stop()
	expiry := time.NewTicker(expiryCheckInterval)
	defer expiry.Stop()
	for {
		select {
		case <-ctx.Done():
			s.release(ctx)
			<-ended
			return nil
		case <-heartbeat.C:
			s.beat(ctx)
		case <-expiry.C:
			s.recompute(ctx)
		case <-s.dirty:
			s.recompute(ctx)
		}
	}
}

// NeedLeaderElection reports false: every replica keeps its own Lease and
// computes its own ring.
func (s *Sharding) NeedLeaderElection() bool {
	return false
}

// beat renews the Lease of this replica, creating it with the first beat: it
// is applied, which takes the one verb. A beat the API server refuses is
// logged and tried again at the next one; the Lease runs out in the meantime,
// as that of a replica that died does.
func (s *Sharding) beat(ctx context.Context) {
	lease := coordinationv1apply.Lease(s.cfg.leaseName(), s.cfg.LeaseNamespace).
		WithAPIVersion(coordinationv1.SchemeGroupVersion.String()).
		WithKind("Lease").
		WithLabels(map[string]string{LeaseLabel: "true"}).
		WithSpec(coordinationv1apply.LeaseSpec().
			WithHolderIdentity(s.cfg.PodName).
			WithLeaseDurationSeconds(int32(s.cfg.LeaseDuration / time.Second)).
			WithRenewTime(metav1.NowMicro()))
	ctx, cancel := context.WithTimeout(ctx, s.cfg.HeartbeatInterval)
	defer cancel()
	if err := s.client.Apply(ctx, lease, client.FieldOwner(fieldManager)); err != nil {
		heartbeatFailures.Inc()
		logf.FromContext(ctx).Error(err, "renewing the shard Lease of this replica")
	}
}

// recompute computes the ring from the Leases the cache holds and replaces
// the last one when the members differ. It fails nothing: a list the cache
// refuses leaves the ring as it was, until the next Lease event or check.
func (s *Sharding) recompute(ctx context.Context) {
	var list coordinationv1.LeaseList
	if err := s.leases.List(ctx, &list); err != nil {
		ringRecomputeFailures.Inc()
		logf.FromContext(ctx).Error(err, "listing the shard Leases; the ring stays as it was")
		return
	}
	members := aliveMembers(list.Items, s.cfg.LeasePrefix, time.Now())
	if last := s.ring.Load(); s.ready.Load() && slices.Equal(members, last.members) {
		return
	}
	s.ring.Store(newRing(s.cfg.PodName, members))
	s.ready.Store(true)
	ringMembers.Set(float64(len(members)))
	mark(s.changed)
	logf.FromContext(ctx).Info("the shard ring changed", "members", members)
}

// release deletes the Lease of this replica, so the others take its keys over
// at once rather than once its Lease ran out. Best effort: a Lease the API
// server keeps is left to run out.
func (s *Sharding) release(ctx context.Context) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: s.cfg.leaseName(), Namespace: s.cfg.LeaseNamespace}}
	if err := s.client.Delete(ctx, lease); err != nil && !apierrors.IsNotFound(err) {
		leaseReleaseFailures.Inc()
		logf.FromContext(ctx).Error(err, "deleting the shard Lease of this replica")
	}
}

// mark leaves one signal on ch; one already there says as much.
func mark(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
