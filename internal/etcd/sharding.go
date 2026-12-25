package etcd

import (
	"context"
	"fmt"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
	"github.com/crochee/etcd-operator/internal/sharding"
)

// ringSyncRequeue is how long a request that came before the ring was
// computed the first time comes back: until then the ring would hold this
// replica alone, and every object would look like this replica's.
const ringSyncRequeue = time.Second

// awaitsRing is how a request ends that came before the ring was computed
// the first time: a requeue, and true. An operator that is not sharded, and
// one whose ring was computed, wait for nothing.
func (o *Options) awaitsRing() (ctrl.Result, bool) {
	if o.shard != nil && !o.shard.Ready() {
		return ctrl.Result{RequeueAfter: ringSyncRequeue}, true
	}
	return ctrl.Result{}, false
}

// admits reports whether a pass over a request of the shard key key goes
// ahead on this replica, and with what result it ends when it does not. Not
// sharded, every pass goes ahead. Sharded, a pass over what another replica
// owns ends with nothing written and no requeue: the events of the object
// reach that replica and not this one, and a RequeueAfter reaches this one
// all the same, as it skips the event filters.
func (o *Options) admits(key string) (ctrl.Result, bool) {
	if result, waiting := o.awaitsRing(); waiting {
		return result, false
	}
	return ctrl.Result{}, o.shard == nil || o.shard.Owns(key)
}

// snapshotShardKey is the shard key of the request an event of the snapshot
// controller maps its object to: the namespace and name of the EtcdSnapshot,
// or of its Job, which is named after the snapshot. An EtcdSnapshot is placed
// under its own name whatever it carries, the backup schedule labels it with
// its cluster, so the one key serves both sources.
func snapshotShardKey(object client.Object) string {
	return ownNameKey(object)
}

// ownNameKey is the shard key of an object placed under its own name, as an
// EtcdCluster and an EtcdSnapshot are: their namespace and name, what their
// passes are admitted under.
func ownNameKey(object client.Object) string {
	return sharding.RequestKey(ctrl.Request{NamespacedName: client.ObjectKeyFromObject(object)})
}

// A replica waits for an event of an object to pass over it, and a replica
// that just came to own one may wait for ever: the events of an object that
// existed before its ring was computed were dropped, the events of one that
// moved to it go on reaching the replica that lost it, and a change in etcd
// is no event at all. The takeover closes that: whenever the members of the
// ring change, the first ring included, it lists from the cache of the
// manager the objects whose shard key this replica owns and hands each to its
// controller, which enqueues it. One runnable serves the three controllers of
// a manager.

// takeover is the shard takeover of a replica: what it hands the three
// controllers, fed by its runnable from the cache of the manager.
type takeover struct {
	client client.Client
	shard  *sharding.Sharding
	// clusters, members and snapshots carry the objects the takeover hands
	// the controller of each kind.
	clusters, members, snapshots chan event.GenericEvent
}

// newTakeover registers on mgr the takeover of the replica whose sharding is
// shard, and returns it: the sources it returns feed the controllers.
func newTakeover(mgr ctrl.Manager, shard *sharding.Sharding) (*takeover, error) {
	t := &takeover{
		client:    mgr.GetClient(),
		shard:     shard,
		clusters:  make(chan event.GenericEvent),
		members:   make(chan event.GenericEvent),
		snapshots: make(chan event.GenericEvent),
	}
	if err := mgr.Add(t); err != nil {
		return nil, fmt.Errorf("registering the shard takeover: %w", err)
	}
	return t, nil
}

// source is the channel source of a controller over the objects the takeover
// hands it: each event enqueues the object under its own name, and the shard
// predicate of the controller stands on it — WatchesRawSource leaves the
// event filter of the builder out — so that a list the ring left stale behind
// meanwhile enqueues nothing the replica no longer owns.
func (t *takeover) source(events <-chan event.GenericEvent, keyOf func(client.Object) string) source.Source {
	return source.Channel[client.Object](events, &handler.EnqueueRequestForObject{},
		source.WithPredicates[client.Object, reconcile.Request](t.shard.Predicate(keyOf)))
}

// Start hands over what the replica comes to own, each time the members of
// the ring change, until the context ends. A list the cache refuses is logged
// and left to the next change.
func (t *takeover) Start(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.shard.Changed():
			if err := t.handOver(ctx); err != nil && ctx.Err() == nil {
				logf.FromContext(ctx).Error(err, "handing over the objects of the shards this replica owns")
			}
		}
	}
}

// NeedLeaderElection reports false: every replica takes over what it owns.
func (t *takeover) NeedLeaderElection() bool {
	return false
}

// handOver lists the EtcdClusters, EtcdMembers and EtcdSnapshots of the cache
// whose shard key this replica owns — the keys their passes are admitted
// under — and sends one event per object down the channel of its controller.
// A send waits for the controller to take the event: none is dropped.
func (t *takeover) handOver(ctx context.Context) error {
	var clusters etcdv1alpha1.EtcdClusterList
	if err := t.client.List(ctx, &clusters); err != nil {
		return fmt.Errorf("listing the EtcdClusters: %w", err)
	}
	for i := range clusters.Items {
		object := &clusters.Items[i]
		if t.shard.Owns(ownNameKey(object)) {
			if err := t.send(ctx, t.clusters, object); err != nil {
				return err
			}
		}
	}
	var members etcdv1alpha1.EtcdMemberList
	if err := t.client.List(ctx, &members); err != nil {
		return fmt.Errorf("listing the EtcdMembers: %w", err)
	}
	for i := range members.Items {
		object := &members.Items[i]
		// A member is placed with the cluster its label names.
		if t.shard.Owns(sharding.Key(object)) {
			if err := t.send(ctx, t.members, object); err != nil {
				return err
			}
		}
	}
	var snapshots etcdv1alpha1.EtcdSnapshotList
	if err := t.client.List(ctx, &snapshots); err != nil {
		return fmt.Errorf("listing the EtcdSnapshots: %w", err)
	}
	for i := range snapshots.Items {
		object := &snapshots.Items[i]
		if t.shard.Owns(ownNameKey(object)) {
			if err := t.send(ctx, t.snapshots, object); err != nil {
				return err
			}
		}
	}
	return nil
}

// send hands object over on to, until the controller takes it or the context
// ends.
func (t *takeover) send(ctx context.Context, to chan<- event.GenericEvent, object client.Object) error {
	select {
	case to <- event.GenericEvent{Object: object}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
