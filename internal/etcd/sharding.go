package etcd

import (
	"context"
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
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

// admits reports whether a pass over an object of the shard key key goes
// ahead on this replica, and with what result it ends when it does not. Not
// sharded, every pass goes ahead. Sharded, no pass goes ahead before the
// ring was computed the first time: the request comes back after a second. A
// pass over what another replica owns ends with nothing written and no
// requeue: the events of the object reach that replica and not this one, and
// a RequeueAfter reaches this one all the same, as it skips the event
// filters.
func (o *Options) admits(key string) (ctrl.Result, bool) {
	if o.shard == nil {
		return ctrl.Result{}, true
	}
	if !o.shard.Ready() {
		return ctrl.Result{RequeueAfter: ringSyncRequeue}, false
	}
	return ctrl.Result{}, o.shard.Owns(key)
}

// sharded wires b, the builder of the controller of kind, into the sharding
// of the replica. Not sharded, b is the builder it was. Sharded, every
// source of the controller stands behind the shard predicate, under the one
// key function, and the objects the shard takeover hands the replica of the
// kind are a source of its own. The entry of the pass is admits: the filter
// and the entry go by the same key, so an event a source maps to a request
// enqueues it for the replica whose pass over it goes ahead.
func (o *Options) sharded(b *builder.Builder, kind shardKind) *builder.Builder {
	if o.shard == nil {
		return b
	}
	return b.WithEventFilter(o.shard.Predicate()).
		WatchesRawSource(o.takeover.source(kind))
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

// shardKind tells the three controllers of the operator apart, each with its
// row in the takeover of a replica.
type shardKind int

const (
	clusters shardKind = iota
	members
	snapshots
	shardKinds
)

// shardRow is one controller of a sharded replica in the takeover of it: the
// kind of the objects it reconciles, where the takeover hands them over, and
// how an empty list of them is made for the cache of the manager to fill.
type shardRow struct {
	// kind names the objects, in the error of a list, in a metric label and
	// in the log line of a takeover.
	kind   string
	events chan event.GenericEvent
	list   func() client.ObjectList
}

// takeover is the shard takeover of a replica: one row per controller, fed by
// its runnable from the cache of the manager.
type takeover struct {
	client client.Client
	shard  *sharding.Sharding
	rows   [shardKinds]shardRow
}

// newTakeover registers on mgr the takeover of the replica whose sharding is
// shard: the three rows of the controllers of the operator, and the runnable
// that feeds them.
func newTakeover(mgr ctrl.Manager, shard *sharding.Sharding) (*takeover, error) {
	t := &takeover{client: mgr.GetClient(), shard: shard}
	t.rows[clusters] = shardRow{kind: "EtcdCluster", events: make(chan event.GenericEvent), list: func() client.ObjectList { return &etcdv1alpha1.EtcdClusterList{} }}
	t.rows[members] = shardRow{kind: "EtcdMember", events: make(chan event.GenericEvent), list: func() client.ObjectList { return &etcdv1alpha1.EtcdMemberList{} }}
	t.rows[snapshots] = shardRow{kind: "EtcdSnapshot", events: make(chan event.GenericEvent), list: func() client.ObjectList { return &etcdv1alpha1.EtcdSnapshotList{} }}
	if err := mgr.Add(t); err != nil {
		return nil, err
	}
	return t, nil
}

// source is the channel source of the controller of kind over the objects
// the takeover hands it: each event enqueues the object under its own name,
// and the shard predicate of the controller stands on it — WatchesRawSource
// leaves the event filter of the builder out — so that a list the ring left
// stale behind meanwhile enqueues nothing the replica no longer owns.
func (t *takeover) source(kind shardKind) source.Source {
	return source.Channel[client.Object](t.rows[kind].events, &handler.EnqueueRequestForObject{},
		source.WithPredicates[client.Object, reconcile.Request](t.shard.Predicate()))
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

// handOver lists, for each kind, the objects of the cache whose shard key
// this replica owns and sends one event per object down the channel of its
// controller. A send waits for the controller to take the event: none is
// dropped. It counts what it handed over of each kind, says so in one log
// line with the members of the ring, and reports the counts to the metrics.
func (t *takeover) handOver(ctx context.Context) error {
	started := time.Now()
	defer func() { sharding.RecordTakeoverDuration(time.Since(started)) }()
	line := []any{"members", t.shard.Members()}
	for i := range t.rows {
		row := &t.rows[i]
		list := row.list()
		if err := t.client.List(ctx, list); err != nil {
			return fmt.Errorf("listing the %ss: %w", row.kind, err)
		}
		handed := 0
		err := meta.EachListItem(list, func(item runtime.Object) error {
			object := item.(client.Object) // the items of a typed list are objects
			if !t.shard.Owns(sharding.Key(object)) {
				return nil
			}
			handed++
			return t.send(ctx, row.events, object)
		})
		if err != nil {
			return err
		}
		t.shard.TookOver(row.kind, handed)
		line = append(line, strings.ToLower(row.kind)+"s", handed)
	}
	logf.FromContext(ctx).Info("the shard takeover", line...)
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
