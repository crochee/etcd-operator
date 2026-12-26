// Command etcd-operator reconciles EtcdCluster resources into etcd clusters,
// member by EtcdMember. The same binary is the snapshot agent: the
// subcommands snapshot-restore and copy-self run inside the seed Pod's init
// containers, and snapshot-save inside the snapshot Job.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
	"github.com/crochee/etcd-operator/controller"
	"github.com/crochee/etcd-operator/internal/snapshot"
)

const (
	// serviceAccountNamespaceFile is where a Pod finds its namespace.
	serviceAccountNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
	// leaderElectionID names the Lease the leader holds.
	leaderElectionID = "etcd-operator.etcd.crochee.io"
	// healthProbeAddress serves the liveness and readiness probes.
	healthProbeAddress = ":8081"
	// metricsAddress serves the Prometheus metrics.
	metricsAddress = ":8080"
	// maxNamespaceLength is the longest Kubernetes namespace name.
	maxNamespaceLength = 63
	// readTimeout bounds reading the service account namespace file.
	readTimeout = time.Second
)

// options is what the flags decide.
type options struct {
	leaderElectionNamespace string
	namespace               string
	memberReadyTimeout      time.Duration
	maxRecreates            int
	maxConcurrentReconciles int
	reconciliationTimeout   time.Duration
	settledRequeue          time.Duration
	formingProtocolTimeout  time.Duration
	maxReconcilesPerSecond  int
	maxEtcdClients          int
	snapshotAgentImage      string
	warmStandby             bool
	sharding                bool
	shardLeaseNamespace     string
	shardLeasePrefix        string
	pprofAddress            string
}

// validate refuses option combinations that would silently fall back to a
// default or make the operator unable to make progress.
func (o options) validate() error {
	if o.memberReadyTimeout <= 0 {
		return fmt.Errorf("--member-ready-timeout must be positive, got %s", o.memberReadyTimeout)
	}
	if o.maxRecreates < 1 {
		return fmt.Errorf("--max-recreates must be at least 1, got %d", o.maxRecreates)
	}
	if o.maxConcurrentReconciles < 1 {
		return fmt.Errorf("--max-concurrent-reconciles must be at least 1, got %d", o.maxConcurrentReconciles)
	}
	if o.reconciliationTimeout <= 0 {
		return fmt.Errorf("--reconciliation-timeout must be positive, got %s", o.reconciliationTimeout)
	}
	if o.settledRequeue < time.Second {
		return fmt.Errorf("--settled-requeue must be at least 1s, got %s", o.settledRequeue)
	}
	if o.formingProtocolTimeout <= 0 {
		return fmt.Errorf("--forming-protocol-timeout must be positive, got %s", o.formingProtocolTimeout)
	}
	if o.maxReconcilesPerSecond < 0 {
		return fmt.Errorf("--max-reconciles-per-second must not be negative, got %d", o.maxReconcilesPerSecond)
	}
	if o.maxEtcdClients < 1 {
		return fmt.Errorf("--max-etcd-clients must be at least 1, got %d", o.maxEtcdClients)
	}
	// A standby stands by for a leader; under sharding every replica
	// reconciles the shards the ring gives it, and there is no leader.
	if o.sharding && o.warmStandby {
		return fmt.Errorf("--warm-standby needs the leader election that --sharding does without: every replica reconciles; pass --sharding=false for leader election")
	}
	return nil
}

func main() {
	if len(os.Args) > 1 && !strings.HasPrefix(os.Args[1], "-") {
		if err := runSubcommand(os.Args[1], os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "etcd-operator:", err)
			os.Exit(1)
		}
		return
	}
	var o options
	zapOpts := zap.Options{Development: false}
	registerFlags(flag.CommandLine, &o, &zapOpts)
	flag.Parse()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zapOpts)))
	if err := run(o); err != nil {
		ctrl.Log.WithName("setup").Error(err, "etcd-operator stopped")
		os.Exit(1)
	}
}

// registerFlags defines the flags of the operator on fs, into o, and the
// logging flags into zapOpts.
func registerFlags(fs *flag.FlagSet, o *options, zapOpts *zap.Options) {
	fs.StringVar(&o.leaderElectionNamespace, "leader-election-namespace", namespaceFromFile(serviceAccountNamespaceFile),
		"Namespace holding the Lease for leader election.")
	fs.StringVar(&o.namespace, "namespace", "",
		"Namespace to watch; empty watches every namespace.")
	fs.DurationVar(&o.memberReadyTimeout, "member-ready-timeout", 5*time.Minute,
		"How long a member may stay unanswered by etcd before its Pod is recreated.")
	fs.IntVar(&o.maxRecreates, "max-recreates", 3,
		"How many Pod recreates a member gets before it is replaced at the same ordinal.")
	fs.IntVar(&o.maxConcurrentReconciles, "max-concurrent-reconciles", 16,
		"How many EtcdClusters, EtcdMembers and EtcdSnapshots reconcile in parallel; one object serializes its own passes.")
	fs.DurationVar(&o.reconciliationTimeout, "reconciliation-timeout", 5*time.Minute,
		"How long one pass over an EtcdCluster, an EtcdMember or an EtcdSnapshot may run before it returns an error and is retried.")
	fs.DurationVar(&o.settledRequeue, "settled-requeue", 30*time.Second,
		"How long a settled EtcdCluster, one that is Ready, scaled to zero or held by another finalizer, waits before its next pass; the pace NOSPACE and CORRUPT alarms are probed at.")
	fs.DurationVar(&o.formingProtocolTimeout, "forming-protocol-timeout", 2*time.Second,
		"How long a pass over a cluster etcd has never answered waits for its member list; every other pass gets ten seconds.")
	fs.IntVar(&o.maxReconcilesPerSecond, "max-reconciles-per-second", 0,
		"How many passes a second each of the three controllers may start, however many of its objects are waiting; zero starts a pass as soon as a worker is free.")
	fs.IntVar(&o.maxEtcdClients, "max-etcd-clients", 4096,
		"How many etcd clients the protocol client pool holds open at once; a cluster of m members holds m + 1, and past the cap a pass dials again, a TLS handshake each time.")
	fs.StringVar(&o.snapshotAgentImage, "snapshot-agent-image", "",
		"Image holding the snapshot agent (this image), required by an EtcdCluster with spec.snapshot and by an EtcdSnapshot.")
	fs.BoolVar(&o.warmStandby, "warm-standby", false,
		"Lets the standby replica start the controller sources and fill its queues before it is leader, so that a leader switch does not begin with a cold cache (controller-runtime EnableWarmup, beta).")
	fs.BoolVar(&o.sharding, "sharding", true,
		"Every replica keeps a Lease and reconciles the shards a ring over the Leases of the replicas gives it, with no leader election; false has the elected leader alone reconcile.")
	fs.StringVar(&o.shardLeaseNamespace, "shard-lease-namespace", "",
		"Namespace of the Leases of the replicas, the operator's own; empty takes the POD_NAMESPACE environment variable.")
	fs.StringVar(&o.shardLeasePrefix, "shard-lease-prefix", "",
		"What the names of the Leases of this Deployment start with, telling them from the other Leases of the namespace; empty takes the operator's own prefix.")
	fs.StringVar(&o.pprofAddress, "pprof-address", "",
		"Address of the Go profiler (pprof) HTTP server, e.g. 127.0.0.1:6060; empty serves none. Keep it off the network and reach it through a port-forward.")
	zapOpts.BindFlags(fs)
}

// runSubcommand dispatches the snapshot agent subcommands.
func runSubcommand(name string, args []string) error {
	switch name {
	case "snapshot-restore":
		return snapshot.CLI(args, os.Stdout, os.Stderr, os.Getenv)
	case "snapshot-save":
		return snapshot.SaveCLI(args, os.Stdout, os.Stderr)
	case "copy-self":
		return snapshot.CopySelf(args)
	default:
		return fmt.Errorf("unknown subcommand %q: snapshot-restore, snapshot-save or copy-self", name)
	}
}

// run wires the manager with the etcd reconciler and serves until asked to
// stop.
func run(o options) error {
	if err := o.validate(); err != nil {
		return err
	}
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(etcdv1alpha1.AddToScheme(scheme))
	utilruntime.Must(certmanagerv1.AddToScheme(scheme))

	cfg, err := ctrl.GetConfig()
	if err != nil {
		return fmt.Errorf("loading the Kubernetes configuration: %w", err)
	}
	cacheOptions, err := cacheOptionsFor(o.namespace)
	if err != nil {
		return err
	}
	mgr, err := ctrl.NewManager(cfg, managerOptionsFor(o, scheme, cacheOptions))
	if err != nil {
		return fmt.Errorf("starting the manager: %w", err)
	}
	// The PKI objects are read through the client of the manager, and so a
	// settled pass asks the API server for nothing: the operator's own carry
	// the cluster label and sit in the cache CacheOptions scopes, and the
	// user's own, the Issuer spec.ca.issuerRef names and its CA Secret, are
	// read through the API reader of the manager.
	if err := controller.SetupWithManager(mgr, controller.Options{
		Client:                  mgr.GetClient(),
		Scheme:                  scheme,
		MemberReadyTimeout:      o.memberReadyTimeout,
		MaxRecreates:            int32(o.maxRecreates),
		SnapshotAgentImage:      o.snapshotAgentImage,
		MaxConcurrentReconciles: o.maxConcurrentReconciles,
		ReconciliationTimeout:   o.reconciliationTimeout,
		SettledRequeue:          o.settledRequeue,
		FormingProtocolTimeout:  o.formingProtocolTimeout,
		MaxReconcilesPerSecond:  o.maxReconcilesPerSecond,
		MaxEtcdClients:          o.maxEtcdClients,
		Sharding:                shardingFor(o),
	}); err != nil {
		return err
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return fmt.Errorf("adding the health check: %w", err)
	}
	if err := mgr.AddReadyzCheck("readyz", cacheReady(mgr.GetCache().WaitForCacheSync)); err != nil {
		return fmt.Errorf("adding the readiness check: %w", err)
	}
	ctrl.Log.WithName("setup").Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		return fmt.Errorf("running the manager: %w", err)
	}
	return nil
}

// cacheOptionsFor returns the manager cache options, scoped to the operator's
// objects and optionally to one namespace.
func cacheOptionsFor(namespace string) (cache.Options, error) {
	opts, err := controller.CacheOptions()
	if err != nil {
		return cache.Options{}, fmt.Errorf("building the cache options: %w", err)
	}
	if namespace != "" {
		opts.DefaultNamespaces = map[string]cache.Config{namespace: {}}
	}
	return opts, nil
}

// controllerConfigFor returns the controller configuration of the manager:
// with warmStandby, the controllers start their sources before the replica is
// leader (controller-runtime's EnableWarmup, beta), so the standby replica
// holds a synced cache and filled queues when leadership passes to it;
// without, the zero value leaves every controller on the default of
// controller-runtime.
func controllerConfigFor(warmStandby bool) config.Controller {
	if !warmStandby {
		return config.Controller{}
	}
	return config.Controller{EnableWarmup: ptr.To(true)}
}

// managerOptionsFor returns the options of the manager. Under sharding every
// replica reconciles the shards the ring gives it and none waits for a
// leader, so the manager holds no leader election; with sharding off it holds
// the one it always did, a Lease in the namespace of the Pod that is released
// when the operator stops.
func managerOptionsFor(o options, scheme *runtime.Scheme, cacheOptions cache.Options) ctrl.Options {
	options := ctrl.Options{
		Scheme:                 scheme,
		Cache:                  cacheOptions,
		Metrics:                metricsserver.Options{BindAddress: metricsAddress},
		HealthProbeBindAddress: healthProbeAddress,
		PprofBindAddress:       o.pprofAddress,
		Controller:             controllerConfigFor(o.warmStandby),
	}
	if o.sharding {
		return options
	}
	options.LeaderElection = true
	options.LeaderElectionID = leaderElectionID
	options.LeaderElectionNamespace = o.leaderElectionNamespace
	options.LeaderElectionReleaseOnCancel = true
	return options
}

// shardingFor returns the sharding the embedded operator is set up with:
// none with --sharding off; with it on, under the lease namespace and prefix
// the flags name, empty leaving the defaults of the package.
func shardingFor(o options) *controller.Sharding {
	if !o.sharding {
		return nil
	}
	return &controller.Sharding{LeaseNamespace: o.shardLeaseNamespace, LeasePrefix: o.shardLeasePrefix}
}

// cacheReady returns the readiness check: the manager is ready once its cache
// has synced, so a Pod is not sent traffic before its controllers can read.
func cacheReady(waitForSync func(context.Context) bool) healthz.Checker {
	return func(req *http.Request) error {
		ctx, cancel := context.WithTimeout(req.Context(), readTimeout)
		defer cancel()
		if !waitForSync(ctx) {
			return errors.New("the cache has not synced yet")
		}
		return nil
	}
}

// namespaceFromFile returns the namespace recorded in the service account
// namespace file, or default outside a cluster. The file is bounded: a
// namespace is at most 63 characters, and anything larger is not one.
func namespaceFromFile(path string) string {
	file, err := os.Open(path)
	if err != nil {
		return "default"
	}
	defer func() {
		// Read-only file; a close failure changes nothing.
		_ = file.Close()
	}()
	// A namespace is at most 63 characters; reading one byte more than that,
	// the newline a file may end with included, tells a longer one.
	data, err := io.ReadAll(io.LimitReader(file, maxNamespaceLength+1))
	if err != nil {
		return "default"
	}
	namespace := strings.TrimSpace(string(data))
	if namespace == "" || len(namespace) > maxNamespaceLength {
		return "default"
	}
	return namespace
}
