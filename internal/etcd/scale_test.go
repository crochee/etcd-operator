//go:build scale

package etcd

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"testing"
	"text/tabwriter"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The scale test: what a settled fleet of many clusters costs one process of
// the operator. It is the big sibling of the budget test: the same fleet, the
// same manager and pool, at the size an operator is deployed for, with the
// settled requeue of production. It is built with the scale tag and run by
// `make scale`, which passes the size of the fleet and the length of the
// window through the environment; the regular suite leaves it out, since one
// run takes minutes. What it measures it prints as one table, and the budgets
// below the table fail the run.

// The environment variables that set the size of the fleet and the length of
// the window, and what the test takes when they name nothing.
const (
	scaleClustersEnv = "SCALE_CLUSTERS"
	scaleWindowEnv   = "SCALE_WINDOW"
	scaleProfileEnv  = "SCALE_PROFILE"

	defaultScaleClusters = 300
	defaultScaleWindow   = 40 * time.Second
	// defaultScaleProfile is where the heap profile of the run is written
	// when SCALE_PROFILE names no file: .metrics/ is not committed.
	defaultScaleProfile = "../../.metrics/scale-heap.pprof"
)

// writeHeapProfile writes the heap profile of the process to the file env
// names, or to fallback when it names none, and returns its path. The profile
// carries the alloc_space samples: `go tool pprof -alloc_space <path>` says
// where the process allocated its bytes, the number the table's allocation
// row counts.
func writeHeapProfile(t *testing.T, env, fallback string) string {
	t.Helper()
	path := os.Getenv(env)
	if path == "" {
		path = fallback
	}
	if dir := filepath.Dir(path); dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("creating the directory of the heap profile %s: %v", path, err)
		}
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("creating the heap profile %s: %v", path, err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Errorf("closing the heap profile %s: %v", path, err)
		}
	}()
	if err := pprof.WriteHeapProfile(f); err != nil {
		t.Fatalf("writing the heap profile %s: %v", path, err)
	}
	return path
}

// allocated returns how many bytes the process has allocated in all, as
// runtime.MemStats counts them.
func allocated() uint64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.TotalAlloc
}

// scaleQuiet is how long the passes over a settled fleet have to write
// nothing for the fleet to count as settled.
const scaleQuiet = time.Second

// scaleSampleInterval is how often the window looks at the workqueues.
const scaleSampleInterval = 100 * time.Millisecond

// rssPerClusterCeiling bounds the resident memory one cluster of three
// members may cost the process, the memory the process holds without any
// cluster counted in: 1 MiB, under twice the 570 KiB a cluster cost at 300
// clusters (167 MiB, of which about 75 are the process and its clients), so
// that the run of 1000 passes as long as its cost per cluster stays within
// three times what it is at 300.
const rssPerClusterCeiling = 1 << 20

// allocationPerPassCeiling bounds what one pass over a settled fleet
// allocates, and allocationPerWindow what the window costs whatever the
// size of the fleet (the two gatherings of the registry, the Client CA
// list): a pass measured 1.8 to 1.9 MiB at 150 clusters of three members,
// so the ceiling is about one and a half times that. It catches a pass that
// starts copying something the size of the fleet, not a few hundred bytes.
const (
	allocationPerPassCeiling = 3 << 20
	allocationPerWindow      = 16 << 20
)

// TestScaleSteadyState runs a manager over SCALE_CLUSTERS settled clusters
// and, once the fleet is settled, watches a window of SCALE_WINDOW: every
// cluster Ready, the passes of the three controllers, what they ask the API
// server for, the pool of protocol clients, the memory of the process and the
// depth of the workqueues. The table in the log is the measurement; the
// budgets under it say what a settled fleet of this size may cost.
func TestScaleSteadyState(t *testing.T) {
	clusters := envClusters(t)
	window := envWindow(t)
	// The passes of a settled cluster come once a period, as in production.
	const period = defaultSettledRequeue
	if window <= period {
		t.Fatalf("%s is %v: the window has to be longer than the settled requeue of %v", scaleWindowEnv, window, period)
	}
	t.Cleanup(func() {
		path := writeHeapProfile(t, scaleProfileEnv, defaultScaleProfile)
		t.Logf("heap profile of the test process: %s (`go tool pprof -alloc_space %s`)", path, path)
	})

	built := time.Now()
	f := newFleet(t, clusters, 3)
	t.Logf("built %d clusters of 3 members in %v", clusters, time.Since(built).Round(time.Millisecond))
	t.Logf("one cluster of the fleet, as the cache of a manager holds it: %s", f.sizes(t))

	// The pool the operator's own dialer runs behind, around the dial of the
	// fleet, registered the way SetupWithManager registers it.
	pool := NewClientPool(f.dial, 0, 0)
	// What the manager asks the API server, seen at its transport.
	requests := &requestCounter{}
	// The passes are counted from before the manager starts: the controllers
	// may have made their first passes by the time the manager's informers
	// are synced.
	started := readReconcileCounts(t)
	startManagerWithCache(t, requests.wrap(controlPlane(t)), fleetCacheOptions(t, f.namespace), func(mgr ctrl.Manager) error {
		if err := mgr.Add(pool); err != nil {
			return fmt.Errorf("registering the protocol client pool: %w", err)
		}
		return SetupWithManager(mgr, Options{Client: mgr.GetClient(), Dial: pool.Dial, SettledRequeue: period})
	})

	// Settle: every cluster has had the pass its creation asked for and
	// reports Ready, and the passes have written nothing for a while. The
	// fleet came up at once and is not staggered by the test: each cluster's
	// next pass lands at the slot of its name in the settled period, so the
	// fleet spreads itself over one period.
	settled(t, f, requests, started, clusters)

	// The window, its allocations counted at the two ends.
	allocatedBefore := allocated()
	before := readCounters(t, requests)
	stop := make(chan struct{})
	sampled := make(chan samples, 1)
	go func() { sampled <- sample(t.Context(), stop, period, before.passes["etcdcluster"]) }()
	start := time.Now()
	err := wait.PollUntilContextTimeout(t.Context(), 100*time.Millisecond, window+time.Minute, true,
		func(context.Context) (bool, error) {
			return time.Since(start) >= window, nil
		})
	if err != nil {
		t.Fatalf("waiting out the window: %v", err)
	}
	elapsed := time.Since(start)
	close(stop)
	queues := <-sampled
	if queues.err != nil {
		t.Fatalf("sampling the workqueues: %v", queues.err)
	}
	after := readCounters(t, requests)
	allocatedInWindow := allocated() - allocatedBefore
	// The sampler is the test's own goroutine: what it allocated while it
	// looked at the queues every scaleSampleInterval is not the operator's.
	allocatedByOperator := uint64(0)
	if allocatedInWindow > queues.allocated {
		allocatedByOperator = allocatedInWindow - queues.allocated
	}
	// The memory the live fleet costs, not what the collector has not yet
	// taken back; the peak says what the process held in between.
	runtime.GC()
	resident, peak := residentMemory(t)

	asked := after.requests.since(before.requests)
	passes := after.passes.since(before.passes)
	seconds := elapsed.Seconds()
	perSecond := func(count float64) string { return fmt.Sprintf("%.2f/s", count/seconds) }
	// mean and slowest render a histogram of the window: the mean of its
	// observations, and the upper bound of the bucket the slowest fell into.
	meanAndSlowest := func(times passTimes) (string, string) {
		if times.count == 0 {
			return "-", "-"
		}
		bound, within := times.slowest()
		slowest := "<=" + bound.Round(10*time.Microsecond).String()
		if !within {
			slowest = ">" + bound.Round(10*time.Microsecond).String()
		}
		return times.mean().Round(10 * time.Microsecond).String(), slowest
	}
	// How the cluster passes fell across the seconds of one settled period:
	// each observed second is wall-clock time modulo the period, so the
	// buckets of one period are compared however long the window runs.
	periodSecs := int64(period / time.Second)
	occupied, busiest := 0, 0.0
	for _, count := range queues.spread {
		if count > 0 {
			occupied++
			busiest = max(busiest, count)
		}
	}

	var table strings.Builder
	report := tabwriter.NewWriter(&table, 0, 0, 2, ' ', 0)
	row := func(what, value string) {
		fmt.Fprintf(report, "%s\t%s\n", what, value)
	}
	for _, controller := range []string{"etcdcluster", "etcdmember", "etcdsnapshot"} {
		times := after.times[controller].since(before.times[controller])
		mean, slowest := meanAndSlowest(times)
		row(controller+" reconciles", fmt.Sprintf("%d (%s)", int(passes[controller]), perSecond(passes[controller])))
		row(controller+" mean duration", mean)
		row(controller+" max duration", slowest)
		row(controller+" errors", fmt.Sprintf("%d", int(after.errors-before.errors)))
	}
	row("pass spread", fmt.Sprintf("%d of %d seconds of the period carry a pass, busiest %d",
		occupied, int(periodSecs), int(busiest)))
	row("api GET", fmt.Sprintf("%d (%s)", asked.gets, perSecond(float64(asked.gets))))
	row("api LIST", fmt.Sprintf("%d (%s)", asked.lists, perSecond(float64(asked.lists))))
	row("api write", fmt.Sprintf("%d (%s)", asked.writes, perSecond(float64(asked.writes))))
	row("pool hits", fmt.Sprintf("%d (%s)", int(after.hits-before.hits), perSecond(after.hits-before.hits)))
	row("pool misses", fmt.Sprintf("%d", int(after.misses-before.misses)))
	row("pool evictions", fmt.Sprintf("%d", int(after.evictions-before.evictions)))
	row("pool entries", fmt.Sprintf("%d", int(after.entries)))
	row("allocation", fmt.Sprintf("%s per pass of the operator (%.1fMiB in the window, %.1fMiB the sampler)",
		kibibytes(float64(allocatedByOperator)/totalPasses(passes)), float64(allocatedInWindow)/(1<<20),
		float64(queues.allocated)/(1<<20)))
	row("memory resident", fmt.Sprintf("%.1fMiB (%.0fKiB per cluster)", float64(resident)/(1<<20),
		float64(resident)/(1<<10)/float64(clusters)))
	row("memory peak", fmt.Sprintf("%.1fMiB", float64(peak)/(1<<20)))
	for _, controller := range []string{"etcdcluster", "etcdmember", "etcdsnapshot"} {
		row("queue depth "+controller, fmt.Sprintf("%.0f (max of %d samples)", queues.depth[controller], queues.count))
		mean, slowest := meanAndSlowest(after.waits[controller].since(before.waits[controller]))
		row("queue wait "+controller, fmt.Sprintf("mean %s, max %s", mean, slowest))
	}
	if err := report.Flush(); err != nil {
		t.Fatalf("writing the table: %v", err)
	}
	t.Logf("scale: %d clusters of 3 members, settled requeue %v, window %v (%v measured)\n"+
		"api requests as the transport of the manager carried them, WATCH excluded; a write is a POST, PUT, PATCH or DELETE.\n%s",
		clusters, period, window, elapsed.Round(10*time.Millisecond), table.String())

	// Budgets. A settled fleet asks the API server for the Client CA Secrets
	// once a period and nothing else, whatever its size.
	if budget := window.Seconds()/period.Seconds() + 2; float64(asked.gets+asked.lists+asked.writes) > budget {
		t.Errorf("a settled fleet of %d clusters should make at most %v requests in %v, made %d: %d GETs, %d LISTs, %d writes",
			clusters, budget, window, asked.gets+asked.lists+asked.writes, asked.gets, asked.lists, asked.writes)
	}
	// Nothing else asked the API server: what the clients of the process
	// count is what the transport of the manager saw, give or take the
	// requests in flight at the edges of the window (inFlightSlack).
	if all, seen := int64(after.allRequests-before.allRequests), asked.gets+asked.lists+asked.writes; all-seen > inFlightSlack || seen-all > inFlightSlack {
		t.Errorf("every request of the window should come from the manager: the process made %d, its transport saw %d",
			all, seen)
	}
	// Every cluster keeps its pass per period: the count of a window is the
	// fleet's size times the periods it holds, give or take the phase of
	// each cluster.
	if expected := float64(clusters) * window.Seconds() / period.Seconds(); passes["etcdcluster"] < 0.8*expected || passes["etcdcluster"] > 1.5*expected {
		t.Errorf("the cluster controller should run %.0f passes over %d clusters in %v, give or take the phase, ran %d",
			expected, clusters, window, int(passes["etcdcluster"]))
	}
	// The fleet spreads itself over one settled period: each cluster comes
	// back at the slot of its name, so one period's passes land across its
	// seconds instead of returning together on the same second. Names
	// thrown at the period's seconds cover about what a random placement
	// does; a fleet returning together covers one or two.
	uncollided := 1 - math.Pow(1-float64(time.Second)/float64(period), float64(clusters))
	expectedSeconds := float64(periodSecs) * uncollided
	if want := max(1, int(expectedSeconds/2)); occupied < want {
		t.Errorf("the fleet of %d clusters should spread over the %v settled period: %d seconds carried a pass, want at least %d",
			clusters, period, occupied, want)
	}
	// No second of the period should carry a burst: at one slot per cluster
	// a second holds about N / P passes, never all of them.
	if ceiling := int(math.Ceil(6*float64(clusters)/float64(periodSecs))) + 2; busiest > float64(max(4, ceiling)) {
		t.Errorf("no second of the %v settled period should carry a burst: the busiest held %d of %d cluster passes, ceiling %d",
			period, int(busiest), clusters, max(4, ceiling))
	}
	if passes["etcdmember"] != 0 || passes["etcdsnapshot"] != 0 {
		t.Errorf("nothing should wake the member or the snapshot controller over a settled fleet, got %v", passes)
	}
	if errors := after.errors - before.errors; errors != 0 {
		t.Errorf("no pass over a settled fleet should fail, %d did", int(errors))
	}
	if misses := after.misses - before.misses; misses != 0 {
		t.Errorf("the passes of the window should dial through the clients the pool holds, %d misses", int(misses))
	}
	// What the passes allocate stays bounded, whatever the size of the
	// fleet: per pass, plus what the window costs on its own.
	if budget := uint64(totalPasses(passes))*allocationPerPassCeiling + allocationPerWindow; allocatedByOperator > budget {
		t.Errorf("the passes over a settled fleet should allocate at most %s per pass and %s per window, allocated %.1fMiB over %.0f passes",
			kibibytes(float64(allocationPerPassCeiling)), kibibytes(float64(allocationPerWindow)),
			float64(allocatedByOperator)/(1<<20), totalPasses(passes))
	}
	if perCluster := float64(resident) / float64(clusters); perCluster > rssPerClusterCeiling {
		t.Errorf("a cluster should cost the process at most %v of resident memory, cost %v",
			kibibytes(rssPerClusterCeiling), kibibytes(perCluster))
	}
}

// totalPasses returns how many passes the three controllers ran in all.
func totalPasses(passes map[string]float64) float64 {
	total := 0.0
	for _, count := range passes {
		total += count
	}
	return total
}

// envClusters returns the size of the fleet SCALE_CLUSTERS asks for, or the
// default when it names none.
func envClusters(t *testing.T) int {
	t.Helper()
	raw, set := os.LookupEnv(scaleClustersEnv)
	if !set || raw == "" {
		return defaultScaleClusters
	}
	clusters, err := strconv.Atoi(raw)
	if err != nil || clusters <= 0 {
		t.Fatalf("%s must be a positive number of clusters, got %q", scaleClustersEnv, raw)
	}
	return clusters
}

// envWindow returns the length of the window SCALE_WINDOW asks for, or the
// default when it names none.
func envWindow(t *testing.T) time.Duration {
	t.Helper()
	raw, set := os.LookupEnv(scaleWindowEnv)
	if !set || raw == "" {
		return defaultScaleWindow
	}
	window, err := time.ParseDuration(raw)
	if err != nil || window <= 0 {
		t.Fatalf("%s must be a positive duration, got %q", scaleWindowEnv, raw)
	}
	return window
}

// settled waits until the cluster controller ran passes passes since before,
// the manager wrote nothing for scaleQuiet, and every cluster of the fleet
// reports Ready.
func settled(t *testing.T, f *fleet, requests *requestCounter, before reconcileCounts, passes int) {
	t.Helper()
	var quietSince time.Time
	var lastWrites int64 = -1
	err := wait.PollUntilContextTimeout(t.Context(), 50*time.Millisecond, 10*time.Minute, true,
		func(context.Context) (bool, error) {
			now := time.Now()
			if writes := requests.writes.Load(); writes != lastWrites {
				lastWrites, quietSince = writes, now
			}
			if now.Sub(quietSince) < scaleQuiet || readReconcileCounts(t).since(before)["etcdcluster"] < float64(passes) {
				return false, nil
			}
			return f.ready(t) == len(f.clusters), nil
		})
	if err != nil {
		t.Fatalf("the fleet never settled: %v", err)
	}
}

// sizes returns the size of one cluster of the fleet, serialized the way
// the cache of a manager holds it: without managed fields, its EtcdCluster
// and, for its first member, the EtcdMember, the Pod and the peer Secret.
func (f *fleet) sizes(t *testing.T) string {
	t.Helper()
	size := func(object client.Object) int {
		held := object.DeepCopyObject().(client.Object)
		held.SetManagedFields(nil)
		encoded, err := json.Marshal(held)
		if err != nil {
			t.Fatalf("measuring %T %s: %v", object, object.GetName(), err)
		}
		return len(encoded)
	}
	first := f.clusters[0].members[0]
	pod := &corev1.Pod{}
	f.get(pod, first.Name)
	secret := &corev1.Secret{}
	f.get(secret, first.Name+peerSuffix)
	return fmt.Sprintf("EtcdCluster %dB, EtcdMember %dB, Pod %dB, peer Secret %dB",
		size(f.clusters[0].cluster), size(first), size(pod), size(secret))
}

// ready counts the clusters of the fleet that report Ready.
func (f *fleet) ready(t *testing.T) int {
	t.Helper()
	var clusters etcdv1alpha1.EtcdClusterList
	if err := f.client.List(t.Context(), &clusters, client.InNamespace(f.namespace)); err != nil {
		t.Fatalf("listing the EtcdClusters of the fleet: %v", err)
	}
	ready := 0
	for i := range clusters.Items {
		condition := meta.FindStatusCondition(clusters.Items[i].Status.Conditions, etcdv1alpha1.ConditionReady)
		if condition != nil && condition.Status == metav1.ConditionTrue {
			ready++
		}
	}
	return ready
}

// counters is what the scale test reads of the process at the two ends of
// its window.
type counters struct {
	requests    counted
	allRequests float64
	passes      reconcileCounts
	times       map[string]passTimes
	waits       map[string]passTimes
	errors      float64
	hits        float64
	misses      float64
	evictions   float64
	entries     float64
}

// readCounters reads the counters of the process: what the transport of the
// manager carried, what every client of the process asked for, the passes of
// the controllers and their durations, and the protocol client pool.
func readCounters(t *testing.T, requests *requestCounter) counters {
	t.Helper()
	entries, err := readGauges("etcd_operator_client_pool_entries")
	if err != nil {
		t.Fatalf("reading the clients of the pool: %v", err)
	}
	return counters{
		requests:    requests.read(),
		allRequests: nonWatchRequests(t),
		passes:      readReconcileCounts(t),
		times:       readHistograms(t, "controller_runtime_reconcile_time_seconds"),
		waits:       readHistograms(t, "workqueue_queue_duration_seconds"),
		errors:      counterValue(t, "controller_runtime_reconcile_errors_total"),
		hits:        counterValue(t, "etcd_operator_client_pool_hits_total"),
		misses:      poolMissCount(t),
		evictions:   counterValue(t, "etcd_operator_client_pool_evictions_total"),
		entries:     entries["etcd_operator_client_pool_entries"][""],
	}
}

// passTimes is what a histogram of the registry holds for one controller:
// how many passes or queue waits it counted, the time they took in all, and
// where they fell. The native buckets are a factor of 2^(2^-schema) apart,
// ten times narrower than the classic ones, so that the slowest one is
// known more closely.
type passTimes struct {
	count       float64
	sum         float64
	upperBounds []float64
	cumulative  []float64
	schema      int32
	native      map[int64]float64
}

// readHistograms reads the histogram named from the registry per controller:
// how long the passes of a controller took, or how long the items of its
// workqueue waited.
func readHistograms(t *testing.T, name string) map[string]passTimes {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gathering the registry: %v", err)
	}
	times := map[string]passTimes{}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			histogram := metric.GetHistogram()
			if histogram == nil {
				continue
			}
			controller := ""
			for _, label := range metric.GetLabel() {
				if label.GetName() == "controller" {
					controller = label.GetValue()
				}
			}
			pass := times[controller]
			pass.count += float64(histogram.GetSampleCount())
			pass.sum += histogram.GetSampleSum()
			for _, bucket := range histogram.GetBucket() {
				pass.upperBounds = append(pass.upperBounds, bucket.GetUpperBound())
				pass.cumulative = append(pass.cumulative, float64(bucket.GetCumulativeCount()))
			}
			// The native buckets: the offset of the first span is the index
			// of its first bucket, the offset of a span after it counts from
			// the end of the span before, and the deltas are what the
			// buckets of the spans hold, in order.
			pass.schema = histogram.GetSchema()
			pass.native = map[int64]float64{}
			deltas := histogram.GetPositiveDelta()
			var index int64
			for i, span := range histogram.GetPositiveSpan() {
				if i == 0 {
					index = int64(span.GetOffset())
				} else {
					index += int64(span.GetOffset())
				}
				for range span.GetLength() {
					if len(deltas) > 0 {
						pass.native[index] += float64(deltas[0])
						deltas = deltas[1:]
					}
					index++
				}
			}
			times[controller] = pass
		}
	}
	return times
}

// since returns the observations made since before.
func (p passTimes) since(before passTimes) passTimes {
	since := passTimes{
		count: p.count - before.count, sum: p.sum - before.sum, upperBounds: p.upperBounds, schema: p.schema,
		native: map[int64]float64{},
	}
	for i, cumulative := range p.cumulative {
		since.cumulative = append(since.cumulative, cumulative-before.cumulative[i])
	}
	for index, count := range p.native {
		if count -= before.native[index]; count > 0 {
			since.native[index] = count
		}
	}
	return since
}

// mean returns how long an observation took on average.
func (p passTimes) mean() time.Duration {
	if p.count == 0 {
		return 0
	}
	return time.Duration(p.sum / p.count * float64(time.Second))
}

// slowest returns the upper bound of the bucket the slowest observation fell
// into, and whether every observation lies within a bucket: one above the
// last bucket of the classic histogram is bounded by that bucket and by
// nothing else.
func (p passTimes) slowest() (time.Duration, bool) {
	var highest int64
	found := false
	for index, count := range p.native {
		if count > 0 && (!found || index > highest) {
			highest, found = index, true
		}
	}
	if found && p.schema >= 0 {
		// Bucket i of schema s holds the values up to 2^((i+1)·2^-s) seconds.
		seconds := math.Exp2(math.Ldexp(float64(highest+1), -int(p.schema)))
		return time.Duration(seconds * float64(time.Second)), true
	}
	for i := len(p.cumulative) - 1; i >= 0; i-- {
		previous := 0.0
		if i > 0 {
			previous = p.cumulative[i-1]
		}
		if p.cumulative[i] > previous {
			return time.Duration(p.upperBounds[i] * float64(time.Second)), true
		}
	}
	if len(p.upperBounds) == 0 {
		return 0, false
	}
	return time.Duration(p.upperBounds[len(p.upperBounds)-1] * float64(time.Second)), false
}

// samples is what the window saw of the workqueues and of the cluster
// controller: the most items each workqueue held ready, over count looks
// taken scaleSampleInterval apart, and how its passes fell in each second of
// the settled period. An item waiting for its requeue is not ready, and one a
// worker took is gone: the depth is what waits for a worker.
type samples struct {
	depth map[string]float64
	count int
	err   error
	// spread is how many cluster passes fell in each second of the settled
	// period, keyed by wall-clock time modulo the period, so the seconds of
	// one period are compared however long the window runs.
	spread map[int64]float64
	// allocated is what the sampler itself allocated in all, which the
	// table takes off the allocation of the window.
	allocated uint64
}

// sample looks at the workqueues and the cluster controller's passes every
// scaleSampleInterval until ctx is done or done is closed, and returns what
// it saw. It is the goroutine of the test, which waits for the samples it
// returns before it reads them. A positive period also records the cluster
// passes per second of that settled period, starting from clusterBefore.
func sample(ctx context.Context, done <-chan struct{}, period time.Duration, clusterBefore float64) samples {
	most := samples{depth: map[string]float64{}, spread: map[int64]float64{}}
	lastCluster := clusterBefore
	ticker := time.NewTicker(scaleSampleInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return most
		case <-done:
			return most
		case <-ticker.C:
			now := time.Now()
			before := allocated()
			gauges, err := readGauges("workqueue_depth")
			most.allocated += allocated() - before
			if err != nil {
				most.err = err
				return most
			}
			for controller, value := range gauges["workqueue_depth"] {
				most.depth[controller] = max(most.depth[controller], value)
			}
			if period > 0 {
				counts, err := gatherReconcileCounts()
				if err != nil {
					most.err = fmt.Errorf("gathering the registry: %w", err)
					return most
				}
				if cluster := counts["etcdcluster"]; cluster > lastCluster {
					most.spread[now.Unix()%int64(period/time.Second)] += cluster - lastCluster
					lastCluster = cluster
				}
			}
			most.count++
		}
	}
}

// readGauges reads the gauges named from the registry: per family, per
// controller, the sum over its label sets, so that the priorities of a
// workqueue count as one queue and a gauge without labels lands under the
// empty controller.
func readGauges(names ...string) (map[string]map[string]float64, error) {
	families, err := metrics.Registry.Gather()
	if err != nil {
		return nil, fmt.Errorf("gathering the registry: %w", err)
	}
	gauges := map[string]map[string]float64{}
	for _, family := range families {
		name := family.GetName()
		if !slices.Contains(names, name) {
			continue
		}
		byController := gauges[name]
		if byController == nil {
			byController = map[string]float64{}
			gauges[name] = byController
		}
		for _, metric := range family.GetMetric() {
			controller := ""
			for _, label := range metric.GetLabel() {
				if label.GetName() == "controller" {
					controller = label.GetValue()
				}
			}
			byController[controller] += metric.GetGauge().GetValue()
		}
	}
	return gauges, nil
}

// residentMemory returns the resident memory of the test process and the
// most it ever held, in bytes, as the kernel counts them.
func residentMemory(t *testing.T) (resident, peak uint64) {
	t.Helper()
	status, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Fatalf("reading the memory of the test process: %v", err)
	}
	for line := range strings.SplitSeq(string(status), "\n") {
		name, value, found := strings.Cut(line, ":")
		if !found || (name != "VmRSS" && name != "VmHWM") {
			continue
		}
		kilobytes, err := strconv.ParseUint(strings.Fields(value)[0], 10, 64)
		if err != nil {
			t.Fatalf("reading the memory of the test process: line %q: %v", line, err)
		}
		if name == "VmRSS" {
			resident = kilobytes * 1024
		} else {
			peak = kilobytes * 1024
		}
	}
	if resident == 0 {
		t.Fatal("the kernel reports no resident memory for the test process")
	}
	return resident, peak
}

// kibibytes renders a number of bytes in KiB, the way the table does.
func kibibytes(count float64) string {
	return fmt.Sprintf("%.0fKiB", count/(1<<10))
}
