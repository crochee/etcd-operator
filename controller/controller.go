// Package controller is the public entry to the etcd operator: a host such as
// kcm-operator embeds the etcd reconciler in its own manager with
// SetupWithManager, and the standalone binary uses the same entry.
package controller

import (
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/crochee/etcd-operator/internal/etcd"
)

// Options are what the embedded etcd operator needs from its host manager.
type Options struct {
	// Client reads and writes the management cluster through the cache of the
	// manager: the EtcdClusters, their EtcdMembers, the objects they own.
	// The EtcdMembers and Pods of a cluster are listed through the index on
	// their cluster label that SetupWithManager registers on that cache, so
	// Client is the client of the manager the reconcilers are registered on,
	// never one talking straight to the API server: it refuses that field
	// selector (see docs/adr/0020-etcdmembers-and-pods-listed-through-the-cluster-label-index.md).
	Client client.Client
	// PKI reads the Secrets, Issuers and Certificates of an EtcdCluster and
	// writes them. Left nil, Client is used: the operator's own PKI objects
	// carry the cluster label, so a cache merged with CacheOptions holds
	// them and a settled pass asks the API server for nothing. A client that
	// talks straight to the API server keeps every PKI read a request, as a
	// host that filters Secrets by another label may want.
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
	// MaxEtcdClients is how many etcd clients that pool holds open at once:
	// a cluster of m members holds m + 1, each about 100KiB of resident
	// memory against a real etcd. Past the cap the clients released longest
	// ago are closed and dialed again, so the handshakes return. Zero takes
	// the default (4096: 1024 three-member clusters).
	MaxEtcdClients int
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
	// reconcile in parallel: as many EtcdClusters, as many EtcdMembers and
	// as many EtcdSnapshots at once. Zero takes the default (16). One object
	// always serializes its own passes.
	MaxConcurrentReconciles int
	// ReconciliationTimeout bounds every pass of the three controllers: a
	// pass still running when it is over returns an error and is tried again
	// later by the workqueue, from what the pass kept. Zero takes the default
	// (5m).
	ReconciliationTimeout time.Duration
	// SettledRequeue is how long a cluster that is Ready, scaled to zero, or
	// held by another finalizer waits before its next pass, and a member
	// whose Pod template cannot be rendered: the pace NOSPACE and CORRUPT
	// alarms are probed at. Zero takes the default (30s).
	SettledRequeue time.Duration
	// FormingProtocolTimeout is how long a pass over a cluster etcd has never
	// answered waits for the member list, in place of the ten seconds every
	// other pass gets: the seed Pod is still starting, so the wait is spent
	// on a member that is not there, and it holds a worker of the cluster
	// controller. Zero takes the default (2s).
	FormingProtocolTimeout time.Duration
	// MaxReconcilesPerSecond is how many passes a second each of the three
	// controllers may start, however many of its objects are waiting: the
	// queue of a controller spaces the starts of its passes instead of
	// letting every worker take an item at once, which bounds what a burst
	// of events asks of the API server. A backlog of N objects is first
	// looked at N / MaxReconcilesPerSecond seconds after it was queued. It is
	// not a throughput knob: measured, it does not make more than 16 workers
	// useful (ADR 0023). Zero, the default, starts a pass as soon as a worker
	// is free.
	MaxReconcilesPerSecond int
}

// SetupWithManager registers the EtcdCluster, EtcdMember and EtcdSnapshot
// reconcilers and their watches on mgr, the protocol client pool behind their
// dialer when opts.Dial is nil, and the cache of the Client CA Secrets. The
// cluster and member controllers watch the Secrets and Certificates of their
// clusters, so that a pass waiting for cert-manager to issue them is woken
// by them. The operator's own PKI objects are read through Client and PKI:
// merge CacheOptions into the cache of mgr, which scopes those two kinds to
// the operator's labels, or pass a client that talks straight to the API
// server as PKI.
func SetupWithManager(mgr ctrl.Manager, opts Options) error {
	return etcd.SetupWithManager(mgr, etcd.Options{
		Client:                  opts.Client,
		PKI:                     opts.PKI,
		Scheme:                  opts.Scheme,
		Recorder:                opts.Recorder,
		Dial:                    opts.Dial,
		MaxEtcdClients:          opts.MaxEtcdClients,
		Now:                     opts.Now,
		MemberReadyTimeout:      opts.MemberReadyTimeout,
		MaxRecreates:            opts.MaxRecreates,
		SnapshotAgentImage:      opts.SnapshotAgentImage,
		MaxConcurrentReconciles: opts.MaxConcurrentReconciles,
		ReconciliationTimeout:   opts.ReconciliationTimeout,
		SettledRequeue:          opts.SettledRequeue,
		FormingProtocolTimeout:  opts.FormingProtocolTimeout,
		MaxReconcilesPerSecond:  opts.MaxReconcilesPerSecond,
	})
}
