// Command etcd-operator reconciles EtcdCluster resources into etcd clusters,
// member by EtcdMember. The same binary is the snapshot agent: the
// subcommands snapshot-restore and copy-self run inside the seed Pod's init
// containers, and snapshot-save inside the snapshot Job.
package main

import (
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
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
)

// options is what the flags decide.
type options struct {
	leaderElectionNamespace string
	memberReadyTimeout      time.Duration
	maxRecreates            int
	maxConcurrentReconciles int
	snapshotAgentImage      string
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
	fs := flag.CommandLine
	fs.StringVar(&o.leaderElectionNamespace, "leader-election-namespace", namespaceFromFile(serviceAccountNamespaceFile),
		"Namespace holding the Lease for leader election.")
	fs.DurationVar(&o.memberReadyTimeout, "member-ready-timeout", 5*time.Minute,
		"How long a member may stay unanswered by etcd before its Pod is recreated.")
	fs.IntVar(&o.maxRecreates, "max-recreates", 3,
		"How many Pod recreates a member gets before it is replaced at the same ordinal.")
	fs.IntVar(&o.maxConcurrentReconciles, "max-concurrent-reconciles", 4,
		"How many EtcdClusters reconcile in parallel; one cluster serializes its own passes.")
	fs.StringVar(&o.snapshotAgentImage, "snapshot-agent-image", "",
		"Image holding the snapshot agent (this image), required by an EtcdCluster with spec.snapshot and by an EtcdSnapshot.")
	zapOpts := zap.Options{Development: false}
	zapOpts.BindFlags(fs)
	flag.Parse()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zapOpts)))
	if err := run(o); err != nil {
		ctrl.Log.WithName("setup").Error(err, "etcd-operator stopped")
		os.Exit(1)
	}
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
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(etcdv1alpha1.AddToScheme(scheme))
	utilruntime.Must(certmanagerv1.AddToScheme(scheme))

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                        scheme,
		Metrics:                       metricsserver.Options{BindAddress: metricsAddress},
		HealthProbeBindAddress:        healthProbeAddress,
		LeaderElection:                true,
		LeaderElectionID:              leaderElectionID,
		LeaderElectionNamespace:       o.leaderElectionNamespace,
		LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		return fmt.Errorf("starting the manager: %w", err)
	}
	pki, err := client.New(ctrl.GetConfigOrDie(), client.Options{Scheme: scheme})
	if err != nil {
		return fmt.Errorf("the client for the certificates of an EtcdCluster: %w", err)
	}
	if err := controller.SetupWithManager(mgr, controller.Options{
		Client:                  mgr.GetClient(),
		PKI:                     pki,
		Scheme:                  scheme,
		MemberReadyTimeout:      o.memberReadyTimeout,
		MaxRecreates:            int32(o.maxRecreates),
		SnapshotAgentImage:      o.snapshotAgentImage,
		MaxConcurrentReconciles: o.maxConcurrentReconciles,
	}); err != nil {
		return err
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return fmt.Errorf("adding the health check: %w", err)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		return fmt.Errorf("adding the ready check: %w", err)
	}
	ctrl.Log.WithName("setup").Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		return fmt.Errorf("running the manager: %w", err)
	}
	return nil
}

// namespaceFromFile returns the namespace recorded in the service account
// namespace file, or default outside a cluster.
func namespaceFromFile(path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return "default"
	}
	if namespace := strings.TrimSpace(string(data)); namespace != "" {
		return namespace
	}
	return "default"
}
