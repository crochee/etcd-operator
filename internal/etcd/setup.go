package etcd

import (
	"fmt"
	"time"

	"go.uber.org/zap"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/crochee/etcd-operator/internal/sharding"
)

// SetupWithManager registers the EtcdCluster, EtcdMember and EtcdSnapshot
// reconcilers on mgr with opts, and what the three share: the protocol client
// pool behind their dialer when opts.Dial is nil, holding opts.MaxEtcdClients
// clients idle for two settled requeues where that is longer than the pool's
// own default, and the cache of the Client CA Secrets that spares a pass its
// list. Left out, PKI is the client, the API reader, the scheme and the
// recorder are the manager's, the pool holds 4096 clients, and the Client CA
// Secrets of a namespace are listed again at most once per settled requeue.
// With opts.Sharding, the operator is one replica of a sharded one: its
// Lease heartbeat and ring are registered on mgr too, the controllers pass
// over the shards this replica owns alone, and each time the ring changes
// the replica takes over the objects that came to be its.
func SetupWithManager(mgr ctrl.Manager, opts Options) error {
	if opts.Client == nil {
		return fmt.Errorf("the etcd operator needs a client")
	}
	if err := registerConfirmedMissMetrics(); err != nil {
		return fmt.Errorf("registering the confirmed-miss metric: %w", err)
	}
	options := opts
	if options.Sharding != nil {
		shard, err := sharding.Setup(mgr, *options.Sharding)
		if err != nil {
			return fmt.Errorf("setting up the sharding: %w", err)
		}
		// The controllers go by the handle; the Config was the request for it.
		options.Sharding, options.shard = nil, shard
		handover, err := newTakeover(mgr, shard)
		if err != nil {
			return fmt.Errorf("setting up the shard takeover: %w", err)
		}
		options.takeover = handover
	}
	if options.PKI == nil {
		options.PKI = options.Client
	}
	if options.APIReader == nil {
		options.APIReader = mgr.GetAPIReader()
	}
	if options.Scheme == nil {
		options.Scheme = mgr.GetScheme()
	}
	if options.Recorder == nil {
		options.Recorder = mgr.GetEventRecorder("etcd-operator")
	}
	dial, err := pooledDialer(options.Dial, mgr, options.MaxEtcdClients, options.settledRequeue())
	if err != nil {
		return err
	}
	options.Dial = dial
	if options.ClientCAs == nil {
		// A Client CA Secret is noticed within two settled periods: the list
		// lives one, and a cluster's pass comes once per one.
		options.ClientCAs = NewClientCAStore(options.settledRequeue(), options.Now)
	}
	reconciler := &EtcdClusterReconciler{Options: options}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("registering the EtcdCluster controller: %w", err)
	}
	members := &EtcdMemberReconciler{Options: reconciler.Options}
	if err := members.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("registering the EtcdMember controller: %w", err)
	}
	snapshots := &EtcdSnapshotReconciler{Options: reconciler.Options}
	if err := snapshots.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("registering the EtcdSnapshot controller: %w", err)
	}
	return nil
}

// runnableAdder is what the protocol client pool needs from the manager: to
// be registered, so the manager starts and stops it with the controllers.
type runnableAdder interface {
	Add(manager.Runnable) error
}

// pooledDialer returns the DialFunc the reconcilers use: the one the host
// injected, as it is; left out, the operator's own dialer behind a protocol
// client pool of maxClients clients registered on mgr (zero takes the
// default, defaultPoolMaxSize) that keeps a client idle for
// poolIdleTTL(settledRequeue).
func pooledDialer(injected DialFunc, mgr runnableAdder, maxClients int, settledRequeue time.Duration) (DialFunc, error) {
	if injected != nil {
		return injected, nil
	}
	pool := NewClientPool(Dialer(zap.NewNop()), poolIdleTTL(settledRequeue), maxClients)
	if err := mgr.Add(pool); err != nil {
		return nil, fmt.Errorf("registering the protocol client pool: %w", err)
	}
	return pool.Dial, nil
}

// poolIdleTTL is how long the pool SetupWithManager builds keeps a client
// idle: its default, or twice the settled requeue where that is longer. A
// settled pass comes once per settled requeue, and a client swept before
// the next one comes back through a handshake.
func poolIdleTTL(settledRequeue time.Duration) time.Duration {
	return max(defaultPoolIdleTTL, 2*settledRequeue)
}
