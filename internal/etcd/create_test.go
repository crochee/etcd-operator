//go:build scale

package etcd

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"text/tabwriter"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The creation storm: what it costs one process of the operator to bring a
// number of EtcdClusters up at once, from nothing to every one of them Ready.
// It is the sibling of the steady-state scale test, and what it measures is
// what that one cannot: the passes of a forming cluster, how long they wait
// for etcd that is not there yet, how many objects a cluster costs the API
// server, and how long the whole fleet takes to come up at a given
// concurrency. What stands in for the world is the storm (storm_test.go).
// The table in the log is the measurement.

// The environment variables that set the storm, and what the test takes when
// they name nothing.
const (
	createClustersEnv       = "CREATE_CLUSTERS"
	createReplicasEnv       = "CREATE_REPLICAS"
	createConcurrencyEnv    = "CREATE_CONCURRENCY"
	createFormingTimeoutEnv = "CREATE_FORMING_TIMEOUT"
	createRateEnv           = "CREATE_RATE"
	createPodDelayEnv       = "CREATE_POD_DELAY"
	createProfileEnv        = "CREATE_PROFILE"

	defaultCreateClusters = 100
	defaultCreateReplicas = 3
	// defaultCreateProfile is where the heap profile of the storm is written
	// when CREATE_PROFILE names no file: .metrics/ is not committed.
	defaultCreateProfile = "../../.metrics/create-heap.pprof"

	// createPollInterval is how often the test looks at what the operator
	// reported.
	createPollInterval = 100 * time.Millisecond
	// createTimeout bounds the whole storm.
	createTimeout = 30 * time.Minute
)

// TestCreateStorm creates CREATE_CLUSTERS EtcdClusters of CREATE_REPLICAS
// members at once and measures what it takes the operator to bring them all
// to Ready: the wall time, how long each cluster took, the passes of the
// three controllers and how long they ran, what they asked the API server
// for, the pool of protocol clients, the memory of the process and the depth
// of the workqueues. CREATE_CONCURRENCY and CREATE_FORMING_TIMEOUT override
// the concurrency of the controllers and the wait of a forming pass, so that
// the same storm can be run at the settings being weighed; CREATE_RATE is
// how many passes a second each controller may start; CREATE_POD_DELAY is
// how long a member Pod takes to start answering.
func TestCreateStorm(t *testing.T) {
	clusters := envInt(t, createClustersEnv, defaultCreateClusters)
	replicas := envInt(t, createReplicasEnv, defaultCreateReplicas)
	concurrency := envInt(t, createConcurrencyEnv, 0)
	formingTimeout := envDuration(t, createFormingTimeoutEnv, 0)
	rate := envInt(t, createRateEnv, 0)
	podDelay := envDuration(t, createPodDelayEnv, 0)

	// The profile is written however the storm ends: one that timed out is
	// the one whose allocations are worth looking at.
	t.Cleanup(func() {
		path := writeHeapProfile(t, createProfileEnv, defaultCreateProfile)
		t.Logf("heap profile of the test process: %s (`go tool pprof -alloc_space %s`)", path, path)
	})

	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	s := newStorm(t, c, namespace, clusters, podDelay)

	requests := &requestCounter{}
	pool := NewClientPool(s.dial, 0, 0)
	options := Options{Dial: pool.Dial, SettledRequeue: defaultSettledRequeue}
	if concurrency > 0 {
		options.MaxConcurrentReconciles = concurrency
	}
	if formingTimeout > 0 {
		options.FormingProtocolTimeout = formingTimeout
	}
	if rate > 0 {
		options.MaxReconcilesPerSecond = rate
	}
	workers := options.MaxConcurrentReconciles
	if workers <= 0 {
		workers = defaultMaxConcurrentReconciles
	}
	before := readCounters(t, requests)
	startManagerWithCache(t, requests.wrap(controlPlane(t)), fleetCacheOptions(t, namespace), func(mgr ctrl.Manager) error {
		if err := mgr.Add(pool); err != nil {
			return fmt.Errorf("registering the protocol client pool: %w", err)
		}
		options.Client = mgr.GetClient()
		return SetupWithManager(mgr, options)
	})
	// The stand-ins run until the storm is over, and are waited for: a
	// stand-in still writing after the test read its counters would be a
	// request the table does not know about.
	world, stopWorld := context.WithCancel(t.Context())
	worldDone := make(chan struct{})
	storm, endStorm := context.WithCancel(t.Context())
	defer endStorm()
	go func() {
		defer close(worldDone)
		if err := s.run(world); err != nil && world.Err() == nil {
			t.Errorf("the stand-ins for cert-manager and kubelet: %v", err)
			// Nothing would bring the clusters up: end the storm now rather
			// than at its timeout.
			endStorm()
		}
	}()

	// The storm: every cluster at once, as a user creating a fleet does.
	started := time.Now()
	allocatedBefore := allocated()
	spec := fmt.Sprintf(`{"version": %q, "replicas": %d}`, stormEtcdVersion, replicas)
	for i := range clusters {
		name := fmt.Sprintf("c%d", i)
		if err := c.Create(t.Context(), newClusterUnstructured(t, namespace, name, spec)); err != nil {
			t.Fatalf("creating EtcdCluster %s: %v", name, err)
		}
	}
	created := time.Since(started)

	stop := make(chan struct{})
	sampled := make(chan samples, 1)
	go func() { sampled <- sample(t.Context(), stop, 0, 0) }()
	readyAt := map[string]time.Time{}
	err := wait.PollUntilContextTimeout(storm, createPollInterval, createTimeout, true,
		func(ctx context.Context) (bool, error) {
			var list etcdv1alpha1.EtcdClusterList
			if err := c.List(ctx, &list, client.InNamespace(namespace)); err != nil {
				return false, err
			}
			now := time.Now()
			for i := range list.Items {
				name := list.Items[i].Name
				if _, seen := readyAt[name]; seen {
					continue
				}
				condition := meta.FindStatusCondition(list.Items[i].Status.Conditions, etcdv1alpha1.ConditionReady)
				if condition != nil && condition.Status == metav1.ConditionTrue {
					readyAt[name] = now
				}
			}
			return len(readyAt) == clusters, nil
		})
	close(stop)
	queues := <-sampled
	if queues.err != nil {
		t.Fatalf("sampling the workqueues: %v", queues.err)
	}
	stopWorld()
	<-worldDone
	elapsed := time.Since(started)
	if err != nil {
		// Why the rest did not: what their Ready condition says, counted.
		var list etcdv1alpha1.EtcdClusterList
		if listErr := c.List(t.Context(), &list, client.InNamespace(namespace)); listErr != nil {
			t.Fatalf("the storm did not come up (%v), and its clusters cannot be listed: %v", err, listErr)
		}
		stuck := map[string]int{}
		for i := range list.Items {
			if _, seen := readyAt[list.Items[i].Name]; seen {
				continue
			}
			condition := meta.FindStatusCondition(list.Items[i].Status.Conditions, etcdv1alpha1.ConditionReady)
			if condition == nil {
				stuck["no Ready condition"]++
				continue
			}
			stuck[condition.Reason+": "+condition.Message]++
		}
		t.Fatalf("the storm did not come up in %v: %d of %d clusters are Ready; the others report %v",
			createTimeout, len(readyAt), clusters, stuck)
	}

	after := readCounters(t, requests)
	allocatedInStorm := allocated() - allocatedBefore
	resident, peak := residentMemory(t)
	allocatedByOperator := uint64(0)
	if allocatedInStorm > queues.allocated {
		allocatedByOperator = allocatedInStorm - queues.allocated
	}
	asked := after.requests.since(before.requests)
	passes := after.passes.since(before.passes)
	seconds := elapsed.Seconds()

	latencies := make([]time.Duration, 0, len(readyAt))
	for _, at := range readyAt {
		latencies = append(latencies, at.Sub(started))
	}
	slices.Sort(latencies)
	percentile := func(p float64) time.Duration {
		return latencies[int(p*float64(len(latencies)-1))].Round(time.Millisecond)
	}

	var table strings.Builder
	report := tabwriter.NewWriter(&table, 0, 0, 2, ' ', 0)
	row := func(what, value string) { fmt.Fprintf(report, "%s\t%s\n", what, value) }
	row("clusters", fmt.Sprintf("%d of %d members, created in %v", clusters, replicas, created.Round(time.Millisecond)))
	row("all Ready after", elapsed.Round(time.Millisecond).String())
	row("cluster Ready p50/p90/max", fmt.Sprintf("%v / %v / %v", percentile(0.5), percentile(0.9), percentile(1)))
	row("concurrency", fmt.Sprintf("%d workers per controller", workers))
	if rate > 0 {
		row("reconciles per second", fmt.Sprintf("%d per controller", rate))
	} else {
		row("reconciles per second", "unpaced")
	}
	row("forming wait", options.formingProtocolTimeout().String())
	row("pod delay", podDelay.String())
	for _, controller := range []string{"etcdcluster", "etcdmember", "etcdsnapshot"} {
		times := sinceOrAll(after.times[controller], before.times[controller])
		row(controller+" passes", fmt.Sprintf("%d (%.2f/s)", int(passes[controller]), passes[controller]/seconds))
		row(controller+" mean duration", times.mean().Round(10*time.Microsecond).String())
		bound, within := times.slowest()
		slowest := "<=" + bound.Round(10*time.Microsecond).String()
		if !within {
			slowest = ">" + bound.Round(10*time.Microsecond).String()
		}
		row(controller+" max duration", slowest)
		row(controller+" worker time", fmt.Sprintf("%.1fs of %.1fs (%.0f%% of %d workers)",
			times.sum, float64(workers)*seconds, 100*times.sum/(float64(workers)*seconds), workers))
		row(controller+" errors", fmt.Sprintf("%d", int(after.errors-before.errors)))
	}
	row("api GET", fmt.Sprintf("%d (%.2f/s)", asked.gets, float64(asked.gets)/seconds))
	row("api LIST", fmt.Sprintf("%d (%.2f/s)", asked.lists, float64(asked.lists)/seconds))
	row("api write", fmt.Sprintf("%d (%.2f/s, %.1f per cluster)", asked.writes, float64(asked.writes)/seconds,
		float64(asked.writes)/float64(clusters)))
	row("pool hits", fmt.Sprintf("%d", int(after.hits-before.hits)))
	row("pool misses", fmt.Sprintf("%d", int(after.misses-before.misses)))
	row("pool evictions", fmt.Sprintf("%d", int(after.evictions-before.evictions)))
	row("pool entries", fmt.Sprintf("%d", int(after.entries)))
	row("allocation", fmt.Sprintf("%s per pass of the operator (%.1fMiB in the storm, %.1fMiB the sampler)",
		kibibytes(float64(allocatedByOperator)/totalPasses(passes)), float64(allocatedInStorm)/(1<<20),
		float64(queues.allocated)/(1<<20)))
	row("memory resident", fmt.Sprintf("%.1fMiB", float64(resident)/(1<<20)))
	row("memory peak", fmt.Sprintf("%.1fMiB", float64(peak)/(1<<20)))
	for _, controller := range []string{"etcdcluster", "etcdmember", "etcdsnapshot"} {
		row("queue depth "+controller, fmt.Sprintf("%.0f (max of %d samples)", queues.depth[controller], queues.count))
	}
	if err := report.Flush(); err != nil {
		t.Fatalf("writing the table: %v", err)
	}
	t.Logf("create: %d clusters of %d members created at once\n"+
		"api requests as the transport of the manager carried them, WATCH excluded; a write is a POST, PUT, PATCH or DELETE.\n%s",
		clusters, replicas, table.String())

	if errors := after.errors - before.errors; errors != 0 {
		t.Errorf("no pass of the storm should fail, %d did", int(errors))
	}
	if rate > 0 {
		// No controller started more passes than its rate allows over the
		// storm; the second more is the one the counters were read in.
		for _, controller := range []string{"etcdcluster", "etcdmember", "etcdsnapshot"} {
			if limit := float64(rate)*(seconds+1) + 3; passes[controller] > limit {
				t.Errorf("%s started %d passes in %.1fs, more than the %d a second it is allowed",
					controller, int(passes[controller]), seconds, rate)
			}
		}
	}
}

// sinceOrAll returns what a histogram holds since before, or all of it when
// before holds nothing: a controller that ran no pass before the storm has
// no buckets to take away.
func sinceOrAll(after, before passTimes) passTimes {
	if len(before.upperBounds) == 0 && len(before.native) == 0 {
		return after
	}
	return after.since(before)
}

// envInt returns the non-negative number the environment variable name
// holds, or fallback when it names nothing.
func envInt(t *testing.T, name string, fallback int) int {
	t.Helper()
	raw, set := os.LookupEnv(name)
	if !set || raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < 0 {
		t.Fatalf("%s must be a number, got %q", name, raw)
	}
	return value
}

// envDuration returns the duration the environment variable name holds, or
// fallback when it names nothing.
func envDuration(t *testing.T, name string, fallback time.Duration) time.Duration {
	t.Helper()
	raw, set := os.LookupEnv(name)
	if !set || raw == "" {
		return fallback
	}
	value, err := time.ParseDuration(raw)
	if err != nil || value < 0 {
		t.Fatalf("%s must be a duration, got %q", name, raw)
	}
	return value
}
