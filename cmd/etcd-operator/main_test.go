package main

import (
	"context"
	"flag"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/crochee/etcd-operator/controller"
)

func TestOptionsValidate(t *testing.T) {
	valid := options{
		memberReadyTimeout:      time.Minute,
		maxRecreates:            3,
		maxConcurrentReconciles: 4,
		reconciliationTimeout:   5 * time.Minute,
		settledRequeue:          30 * time.Second,
		formingProtocolTimeout:  2 * time.Second,
		maxEtcdClients:          4096,
	}
	if err := valid.validate(); err != nil {
		t.Fatalf("valid options were refused: %v", err)
	}
	// Sharding alone, with the lease namespace and prefix left to the
	// package defaults or named, takes nothing away from the other options.
	sharded := valid
	sharded.sharding = true
	if err := sharded.validate(); err != nil {
		t.Fatalf("sharded options were refused: %v", err)
	}
	sharded.shardLeaseNamespace, sharded.shardLeasePrefix = "operators", "etcd-"
	if err := sharded.validate(); err != nil {
		t.Fatalf("sharded options naming their Lease were refused: %v", err)
	}
	for name, mutate := range map[string]func(*options){
		"zero ready timeout":              func(o *options) { o.memberReadyTimeout = 0 },
		"negative ready timeout":          func(o *options) { o.memberReadyTimeout = -time.Second },
		"zero recreates":                  func(o *options) { o.maxRecreates = 0 },
		"negative concurrency":            func(o *options) { o.maxConcurrentReconciles = -1 },
		"zero concurrency":                func(o *options) { o.maxConcurrentReconciles = 0 },
		"zero reconciliation timeout":     func(o *options) { o.reconciliationTimeout = 0 },
		"negative reconciliation timeout": func(o *options) { o.reconciliationTimeout = -time.Second },
		// The settled requeue is the alarm probe pace: a sub-second one would
		// hammer etcd and the API server for nothing.
		"sub-second settled requeue": func(o *options) { o.settledRequeue = 500 * time.Millisecond },
		"zero settled requeue":       func(o *options) { o.settledRequeue = 0 },
		"negative settled requeue":   func(o *options) { o.settledRequeue = -time.Second },
		// A pass over a cluster that is forming waits this long for a member
		// that is not there yet: no wait at all asks etcd nothing.
		"zero forming wait":     func(o *options) { o.formingProtocolTimeout = 0 },
		"negative forming wait": func(o *options) { o.formingProtocolTimeout = -time.Second },
		// A rate that paces nothing is the absence of a rate, zero; one that
		// paces backwards would never start a pass.
		"negative reconciles per second": func(o *options) { o.maxReconcilesPerSecond = -1 },
		// A pool without a client holds nothing: every dial would be a handshake.
		"zero etcd clients":     func(o *options) { o.maxEtcdClients = 0 },
		"negative etcd clients": func(o *options) { o.maxEtcdClients = -1 },
		// A standby stands by for a leader; under sharding every replica
		// reconciles and there is no leader to wait for.
		"warm standby under sharding": func(o *options) { o.sharding, o.warmStandby = true, true },
	} {
		t.Run(name, func(t *testing.T) {
			o := valid
			mutate(&o)
			if err := o.validate(); err == nil {
				t.Error("invalid options should be refused")
			}
		})
	}
}

func TestOptionsValidateAcceptsTheSmallestValues(t *testing.T) {
	smallest := options{
		memberReadyTimeout:      time.Nanosecond,
		maxRecreates:            1,
		maxConcurrentReconciles: 1,
		reconciliationTimeout:   time.Nanosecond,
		settledRequeue:          time.Second,
		formingProtocolTimeout:  time.Nanosecond,
		maxEtcdClients:          1,
	}
	if err := smallest.validate(); err != nil {
		t.Errorf("the smallest values are valid: %v", err)
	}
}

// Sharding is on by default, and the lease namespace and prefix are left to
// the package defaults — the POD_NAMESPACE environment variable and the
// operator's own prefix — until the flags name them. A value the flag cannot
// take is refused by the parser, as for every flag.
func TestShardingIsOnByDefault(t *testing.T) {
	parse := func(t *testing.T, args ...string) options {
		t.Helper()
		var o options
		fs := flag.NewFlagSet("etcd-operator", flag.ContinueOnError)
		registerFlags(fs, &o, &zap.Options{})
		if err := fs.Parse(args); err != nil {
			t.Fatalf("parsing %v: %v", args, err)
		}
		return o
	}
	def := parse(t)
	if !def.sharding || def.shardLeaseNamespace != "" || def.shardLeasePrefix != "" {
		t.Errorf("the flags should leave sharding on and name no lease namespace nor prefix, got %+v", def)
	}
	off := parse(t, "--sharding=false")
	if off.sharding {
		t.Error("--sharding=false should turn sharding off")
	}
	named := parse(t, "--shard-lease-namespace=operators", "--shard-lease-prefix=etcd-")
	if !named.sharding || named.shardLeaseNamespace != "operators" || named.shardLeasePrefix != "etcd-" {
		t.Errorf("the flags should name the lease namespace and prefix, got %+v", named)
	}
	var refused options
	fs := flag.NewFlagSet("etcd-operator", flag.ContinueOnError)
	registerFlags(fs, &refused, &zap.Options{})
	if err := fs.Parse([]string{"--sharding=maybe"}); err == nil {
		t.Error("a value --sharding cannot take should be refused")
	}
}

// Under sharding the manager holds no leader election: every replica
// reconciles the shards the ring gives it, and none waits for a Lease. With
// sharding off the manager is the one it was, leader election in the
// namespace of the Pod included, and the release of the Lease on cancel.
func TestManagerOptionsDropLeaderElectionOnlyUnderSharding(t *testing.T) {
	o := options{leaderElectionNamespace: "operators"}
	elected := managerOptionsFor(o, runtime.NewScheme(), ctrl.Options{}.Cache)
	if !elected.LeaderElection || elected.LeaderElectionID != leaderElectionID ||
		elected.LeaderElectionNamespace != "operators" || !elected.LeaderElectionReleaseOnCancel {
		t.Errorf("without sharding the manager should hold the leader election as before, got %+v", elected)
	}
	o.sharding = true
	sharded := managerOptionsFor(o, runtime.NewScheme(), ctrl.Options{}.Cache)
	if sharded.LeaderElection || sharded.LeaderElectionID != "" || sharded.LeaderElectionNamespace != "" || sharded.LeaderElectionReleaseOnCancel {
		t.Errorf("under sharding the manager should hold no leader election, got %+v", sharded)
	}
	if sharded.Scheme == nil || sharded.Cache.DefaultNamespaces != nil || sharded.Metrics.BindAddress != elected.Metrics.BindAddress ||
		sharded.HealthProbeBindAddress != elected.HealthProbeBindAddress || sharded.Controller.EnableWarmup != nil {
		t.Errorf("under sharding the manager should be the same manager otherwise, got %+v", sharded)
	}
}

// The embedded operator is told to shard with the lease namespace and prefix
// the flags name, and not at all with sharding off.
func TestShardingForFollowsTheFlags(t *testing.T) {
	if got := shardingFor(options{shardLeaseNamespace: "operators"}); got != nil {
		t.Errorf("with sharding off the operator should not be sharded, got %+v", got)
	}
	want := &controller.Sharding{LeaseNamespace: "operators", LeasePrefix: "etcd-"}
	if got := shardingFor(options{sharding: true, shardLeaseNamespace: "operators", shardLeasePrefix: "etcd-"}); got == nil || *got != *want {
		t.Errorf("with sharding on the operator should shard as the flags say, got %+v, want %+v", got, want)
	}
	if got := shardingFor(options{sharding: true}); got == nil || *got != (controller.Sharding{}) {
		t.Errorf("with sharding on and nothing named the package defaults should stand, got %+v", got)
	}
}

func TestNamespaceFromFileLengthBoundaries(t *testing.T) {
	dir := t.TempDir()
	longest := strings.Repeat("n", maxNamespaceLength)
	exact := filepath.Join(dir, "exact")
	if err := os.WriteFile(exact, []byte(longest+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := namespaceFromFile(exact); got != longest {
		t.Errorf("a namespace of %d characters should be read, got %q", maxNamespaceLength, got)
	}
	tooLong := filepath.Join(dir, "too-long")
	if err := os.WriteFile(tooLong, []byte(longest+"n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := namespaceFromFile(tooLong); got != "default" {
		t.Errorf("a namespace of %d characters should fall back to default, got %q", maxNamespaceLength+1, got)
	}
}

func TestCacheOptionsForNamespace(t *testing.T) {
	opts, err := cacheOptionsFor("")
	if err != nil {
		t.Fatalf("cacheOptionsFor empty: %v", err)
	}
	if opts.DefaultNamespaces != nil {
		t.Errorf("no namespace should cache every namespace, got %v", opts.DefaultNamespaces)
	}
	opts, err = cacheOptionsFor("etcd-system")
	if err != nil {
		t.Fatalf("cacheOptionsFor namespace: %v", err)
	}
	if _, ok := opts.DefaultNamespaces["etcd-system"]; !ok || len(opts.DefaultNamespaces) != 1 {
		t.Errorf("the namespace should scope the cache to itself, got %v", opts.DefaultNamespaces)
	}
	if len(opts.ByObject) == 0 {
		t.Error("the scoped cache options should keep the operator's ByObject scopes")
	}
}

// The standby replica is of use after a leader switch only with its cache and
// its queues warm: with -warm-standby the manager lets the controllers start
// their sources before the replica is leader; without it controller-runtime's
// default stands, and nothing warms up.
func TestControllerConfigForWarmStandby(t *testing.T) {
	if config := controllerConfigFor(false); config.EnableWarmup != nil {
		t.Errorf("without -warm-standby the manager should take controller-runtime's default, got EnableWarmup %v", *config.EnableWarmup)
	}
	config := controllerConfigFor(true)
	if config.EnableWarmup == nil || !*config.EnableWarmup {
		t.Errorf("with -warm-standby the controllers should start their sources before the replica is leader, got %+v", config)
	}
}

func TestCacheReadyWaitsForSync(t *testing.T) {
	req := httptest.NewRequest("GET", "/readyz", nil)
	if err := cacheReady(func(context.Context) bool { return false })(req); err == nil {
		t.Error("readiness must fail while the cache has not synced")
	}
	if err := cacheReady(func(ctx context.Context) bool {
		_, ok := ctx.Deadline()
		return ok
	})(req); err != nil {
		t.Errorf("readiness should pass once the cache has synced: %v", err)
	}
}

func TestNamespaceFromFileBoundsItsInput(t *testing.T) {
	dir := t.TempDir()
	valid := filepath.Join(dir, "namespace")
	if err := os.WriteFile(valid, []byte("etcd-operator-system\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := namespaceFromFile(valid); got != "etcd-operator-system" {
		t.Errorf("namespaceFromFile = %q, want etcd-operator-system", got)
	}
	oversized := filepath.Join(dir, "oversized")
	if err := os.WriteFile(oversized, []byte(strings.Repeat("n", 100)), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := namespaceFromFile(oversized); got != "default" {
		t.Errorf("an oversized namespace file should fall back to default, got %q", got)
	}
	if got := namespaceFromFile(filepath.Join(dir, "missing")); got != "default" {
		t.Errorf("a missing namespace file should fall back to default, got %q", got)
	}
}

// The profiler of the manager is off unless the flag names an address: a
// port at which anyone who can reach the Pod could profile the operator is
// not a default. The address the flag names is the one the manager serves.
func TestPprofAddressIsOffUnlessTheFlagNamesOne(t *testing.T) {
	var o options
	fs := flag.NewFlagSet("etcd-operator", flag.ContinueOnError)
	registerFlags(fs, &o, &zap.Options{})
	if err := fs.Parse(nil); err != nil {
		t.Fatalf("parsing no arguments: %v", err)
	}
	if o.pprofAddress != "" {
		t.Errorf("the profiler should be off by default, got %q", o.pprofAddress)
	}
	if got := managerOptionsFor(o, runtime.NewScheme(), ctrl.Options{}.Cache).PprofBindAddress; got != "" {
		t.Errorf("the manager should serve no profiler by default, got %q", got)
	}
	if err := fs.Parse([]string{"--pprof-address=127.0.0.1:6060"}); err != nil {
		t.Fatalf("parsing --pprof-address: %v", err)
	}
	if got := managerOptionsFor(o, runtime.NewScheme(), ctrl.Options{}.Cache).PprofBindAddress; got != "127.0.0.1:6060" {
		t.Errorf("the manager should serve the profiler at the address the flag names, got %q", got)
	}
}
