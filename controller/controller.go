// Package controller is the public entry to the etcd operator: a host such as
// kcm-operator embeds the etcd reconciler in its own manager with
// SetupWithManager, and the standalone binary uses the same entry.
package controller

import (
	"fmt"
	"time"

	"go.uber.org/zap"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/crochee/etcd-operator/internal/etcd"
)

// Options are what the embedded etcd operator needs from its host manager.
type Options struct {
	// Client reads and writes the management cluster through the cache of the
	// manager: the EtcdClusters, their EtcdMembers, the objects they own.
	Client client.Client
	// PKI reads and writes the Secrets, Issuers and Certificates of an
	// EtcdCluster straight to the API server. Left nil, Client is used.
	PKI client.Client
	// Scheme knows the types whose owner references are set. Left nil,
	// options.Scheme of the manager is used.
	Scheme *runtime.Scheme
	// Recorder records the events of the EtcdClusters. Left nil, the
	// manager's event recorder is used.
	Recorder events.EventRecorder
	// Dial opens the etcd protocol. Left nil, the client/v3 dialer is used
	// behind a protocol client pool that the manager starts and stops: a
	// client stays open for the next pass of the same endpoints and
	// identity.
	Dial etcd.DialFunc
	// Now is the clock condition times count on; nil takes time.Now.
	Now func() time.Time
	// MemberReadyTimeout is how long a member may stay unanswered before its
	// Pod is recreated. Zero takes the default (5m).
	MemberReadyTimeout time.Duration
	// MaxRecreates is how many Pod recreates a member gets before it is
	// replaced. Zero takes the default (3).
	MaxRecreates int32
	// SnapshotAgentImage is the image holding the snapshot agent (this
	// project's image): required by a cluster with spec.snapshot and by an
	// EtcdSnapshot.
	SnapshotAgentImage string
	// MaxConcurrentReconciles is how many objects the three controllers
	// reconcile in parallel: as many EtcdClusters, as many EtcdMembers and as
	// many EtcdSnapshots at once. Zero takes the default (4). One object
	// always serializes its own passes.
	MaxConcurrentReconciles int
	// ReconciliationTimeout bounds every pass of the three controllers: a
	// pass still running when it is over returns an error and is tried again
	// later by the workqueue, from what the pass kept. Zero takes the default
	// (5m).
	ReconciliationTimeout time.Duration
}

// SetupWithManager registers the EtcdCluster, EtcdMember and EtcdSnapshot
// reconcilers and their watches on mgr, and the protocol client pool behind
// their dialer when opts.Dial is nil.
func SetupWithManager(mgr ctrl.Manager, opts Options) error {
	if opts.Client == nil {
		return fmt.Errorf("the etcd operator needs a client")
	}
	pki := opts.PKI
	if pki == nil {
		pki = opts.Client
	}
	scheme := opts.Scheme
	if scheme == nil {
		scheme = mgr.GetScheme()
	}
	recorder := opts.Recorder
	if recorder == nil {
		recorder = mgr.GetEventRecorder("etcd-operator")
	}
	dial, err := dialer(opts.Dial, mgr)
	if err != nil {
		return err
	}
	reconciler := &etcd.EtcdClusterReconciler{Options: etcd.Options{
		Client:                  opts.Client,
		PKI:                     pki,
		Scheme:                  scheme,
		Recorder:                recorder,
		Dial:                    dial,
		Now:                     opts.Now,
		APIReader:               mgr.GetAPIReader(),
		MemberReadyTimeout:      opts.MemberReadyTimeout,
		MaxRecreates:            opts.MaxRecreates,
		SnapshotAgentImage:      opts.SnapshotAgentImage,
		MaxConcurrentReconciles: opts.MaxConcurrentReconciles,
		ReconciliationTimeout:   opts.ReconciliationTimeout,
	}}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("registering the EtcdCluster controller: %w", err)
	}
	members := &etcd.EtcdMemberReconciler{Options: reconciler.Options}
	if err := members.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("registering the EtcdMember controller: %w", err)
	}
	snapshots := &etcd.EtcdSnapshotReconciler{Options: reconciler.Options}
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
// client pool registered on mgr.
func dialer(injected etcd.DialFunc, mgr runnableAdder) (etcd.DialFunc, error) {
	if injected != nil {
		return injected, nil
	}
	pool := etcd.NewClientPool(etcd.Dialer(zap.NewNop()), 0, 0)
	if err := mgr.Add(pool); err != nil {
		return nil, fmt.Errorf("registering the protocol client pool: %w", err)
	}
	return pool.Dial, nil
}
