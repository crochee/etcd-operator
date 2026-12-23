package etcd

import (
	"fmt"

	"go.uber.org/zap"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

// SetupWithManager registers the EtcdCluster, EtcdMember and EtcdSnapshot
// reconcilers on mgr with opts, and what the three share: the protocol client
// pool behind their dialer when opts.Dial is nil, holding opts.MaxEtcdClients
// clients, and the cache of the Client CA Secrets that spares a pass its
// list. Left out, PKI is the client, the API reader, the scheme and the
// recorder are the manager's, the pool holds 4096 clients, and the Client CA
// Secrets are listed again at most once per settled requeue.
func SetupWithManager(mgr ctrl.Manager, opts Options) error {
	if opts.Client == nil {
		return fmt.Errorf("the etcd operator needs a client")
	}
	options := opts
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
	dial, err := dialer(options.Dial, mgr, options.MaxEtcdClients)
	if err != nil {
		return err
	}
	options.Dial = dial
	if options.ClientCAs == nil {
		// The Client CA Secrets are noticed at most one settled period late,
		// the bound a pass listing them every time gave.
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

// dialer returns the DialFunc the reconcilers use: the one the host
// injected, as it is; left out, the operator's own dialer behind a protocol
// client pool of maxClients clients registered on mgr (zero takes the
// default, defaultPoolMaxSize).
func dialer(injected DialFunc, mgr runnableAdder, maxClients int) (DialFunc, error) {
	if injected != nil {
		return injected, nil
	}
	pool := NewClientPool(Dialer(zap.NewNop()), 0, maxClients)
	if err := mgr.Add(pool); err != nil {
		return nil, fmt.Errorf("registering the protocol client pool: %w", err)
	}
	return pool.Dial, nil
}
