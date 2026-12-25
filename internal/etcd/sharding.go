package etcd

import (
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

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
	return sharding.RequestKey(ctrl.Request{NamespacedName: client.ObjectKeyFromObject(object)})
}
