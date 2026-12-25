package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/yaml"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// etcdScheme knows the Kubernetes types, the etcd.crochee.io types and the cert-manager
// types the controllers of an EtcdCluster write, so that clients can address
// them and owner references can be set.
var etcdScheme = func() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(etcdv1alpha1.AddToScheme(s))
	utilruntime.Must(certmanagerv1.AddToScheme(s))
	return s
}()

// One management control plane serves the whole package: installing the CRDs
// is the expensive part of envtest, and every test works on objects named
// after itself.
var testEnv *envtest.Environment
var testCfg *rest.Config

func TestMain(m *testing.M) {
	if spec, set := os.LookupEnv(guardEnv); set {
		// A copy of this binary that guards the control plane of the process
		// that started it.
		//
		// An interrupt that stops the tests must not stop the guard before
		// it has cleaned up after them.
		signal.Ignore(os.Interrupt, syscall.SIGTERM)
		os.Exit(runGuard(os.Stdin, spec))
	}
	if _, set := os.LookupEnv("KUBEBUILDER_ASSETS"); !set {
		fmt.Fprintln(os.Stderr, "KUBEBUILDER_ASSETS is not set; run `make test` or `make test-envtest`")
		os.Exit(1)
	}
	logf.SetLogger(zap.New(zap.WriteTo(os.Stderr), zap.UseDevMode(true)))

	testEnv = &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
		CRDs:                  certManagerCRDs(),
	}
	var err error
	if testCfg, err = testEnv.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "unable to start the envtest control plane: %v\n", err)
		os.Exit(1)
	}
	if err := armControlPlaneGuard(); err != nil {
		fmt.Fprintf(os.Stderr, "the envtest control plane has no guard: %v\n", err)
	}

	code := m.Run()
	if err := testEnv.Stop(); err != nil {
		fmt.Fprintf(os.Stderr, "unable to stop the envtest control plane: %v\n", err)
		os.Exit(1)
	}
	os.Exit(code)
}

// A test that panics, a test that calls os.Exit, a timeout of `go test` and
// a kill of this process all end it without running the code after m.Run():
// the API server and etcd envtest started would keep running, holding their
// ports and a third of a gigabyte, until someone finds them. The guard is a
// copy of this binary, told through guardEnv what to kill, that waits for the
// end of its standard input: this process holds the other end of that pipe
// open for as long as it lives, so the end of the input is this process
// dying, however it dies.

// guardEnv names the variable that tells a copy of this binary it is the
// guard of a control plane, and what it guards.
const guardEnv = "ETCD_OPERATOR_TEST_GUARD"

// guardTarget is a process the guard is to kill, by the pid and the command
// line it was started with: it kills nothing that runs another command, so
// a pid another process took over after the control plane ended is safe.
type guardTarget struct {
	Pid     int    `json:"pid"`
	Command string `json:"command"`
}

// guardStdin is the write end of the guard's standard input, held open for
// the life of this process.
var guardStdin *os.File

// armControlPlaneGuard starts the guard of the control plane this process
// started: the processes of the API server and etcd, which are its children.
func armControlPlaneGuard() error {
	targets, err := controlPlaneTargets()
	if err != nil {
		return err
	}
	if len(targets) == 0 {
		return errors.New("no API server or etcd runs as a child of this process")
	}
	self, err := os.Executable()
	if err != nil {
		return fmt.Errorf("finding this test binary: %w", err)
	}
	spec, err := json.Marshal(targets)
	if err != nil {
		return fmt.Errorf("encoding what the guard is told of: %w", err)
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		return fmt.Errorf("opening the input of the guard: %w", err)
	}
	// No output: the guard must not hold the pipe `go test` reads this
	// process's output from open after this process ends.
	guard := exec.Command(self)
	guard.Env = append(os.Environ(), guardEnv+"="+string(spec))
	guard.Stdin = reader
	if err := guard.Start(); err != nil {
		_ = reader.Close()
		_ = writer.Close()
		return fmt.Errorf("starting the guard: %w", err)
	}
	_ = reader.Close()
	guardStdin = writer
	return nil
}

// controlPlaneTargets returns the processes this one started for the control
// plane: its children that run the API server or etcd, with the command line
// each runs. It reads them from ps, which is the one tool that lists
// processes with their parents on every system this suite runs on; without it
// there is nothing to tell the guard of, and that is reported.
func controlPlaneTargets() ([]guardTarget, error) {
	out, err := exec.Command("ps", "-ww", "-axo", "pid=,ppid=,args=").Output()
	if err != nil {
		return nil, fmt.Errorf("listing the processes: %w", err)
	}
	self := os.Getpid()
	var targets []guardTarget
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		pid, err := strconv.Atoi(fields[0])
		if err != nil {
			continue
		}
		if ppid, err := strconv.Atoi(fields[1]); err != nil || ppid != self {
			continue
		}
		if !strings.HasSuffix(fields[2], "/kube-apiserver") && !strings.HasSuffix(fields[2], "/etcd") {
			continue
		}
		targets = append(targets, guardTarget{Pid: pid, Command: strings.Join(fields[2:], " ")})
	}
	return targets, nil
}

// runGuard is the guard: it waits for the end of its input, which is the
// process that started it dying, and then kills every process it was told of
// that still runs the command it was told of. It ends with 1, killing
// nothing, when what it is told of is not something it can read.
func runGuard(stdin io.Reader, spec string) int {
	var targets []guardTarget
	if err := json.Unmarshal([]byte(spec), &targets); err != nil {
		return 1
	}
	_, _ = io.Copy(io.Discard, stdin)
	for _, target := range targets {
		killGuarded(target)
	}
	return 0
}

// killGuarded kills the process of target and reports whether it did: only
// while the process runs the command line the guard was told of.
func killGuarded(target guardTarget) bool {
	line, running := commandLine(target.Pid)
	if !running || line != target.Command {
		return false
	}
	process, err := os.FindProcess(target.Pid)
	if err != nil {
		return false
	}
	return process.Signal(os.Kill) == nil
}

// commandLine returns the command line the process pid runs now, and false
// when it runs none: it is gone, it is a zombie, or it cannot be told. It
// reads /proc where there is one and asks ps elsewhere.
func commandLine(pid int) (string, bool) {
	if _, err := os.Stat("/proc/self/cmdline"); err == nil {
		raw, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/cmdline")
		if err != nil {
			return "", false
		}
		line := strings.TrimSpace(strings.ReplaceAll(string(raw), "\x00", " "))
		return line, line != ""
	}
	out, err := exec.Command("ps", "-ww", "-p", strconv.Itoa(pid), "-o", "args=").Output()
	if err != nil {
		return "", false
	}
	line := strings.TrimSpace(string(out))
	return line, line != ""
}

// certManagerCRDs returns the CRDs of cert-manager that the operator writes
// to, exactly as the dependency ships them: the control plane has to know
// their schema to store an Issuer or a Certificate, and to judge one.
func certManagerCRDs() []*apiextensionsv1.CustomResourceDefinition {
	// The module directory is where `go list` says it is; the tests run under
	// the module that requires cert-manager.
	dir, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "github.com/cert-manager/cert-manager").Output()
	if err != nil {
		fmt.Fprintf(os.Stderr, "finding the cert-manager module: %v\n", err)
		os.Exit(1)
	}
	files := []string{"cert-manager.io_issuers.yaml", "cert-manager.io_certificates.yaml"}
	crds := make([]*apiextensionsv1.CustomResourceDefinition, 0, len(files))
	for _, file := range files {
		data, err := os.ReadFile(filepath.Join(strings.TrimSpace(string(dir)), "deploy", "crds", file))
		if err != nil {
			fmt.Fprintf(os.Stderr, "reading the cert-manager CRD %s: %v\n", file, err)
			os.Exit(1)
		}
		crd := &apiextensionsv1.CustomResourceDefinition{}
		if err := yaml.Unmarshal(data, crd); err != nil {
			fmt.Fprintf(os.Stderr, "parsing the cert-manager CRD %s: %v\n", file, err)
			os.Exit(1)
		}
		crds = append(crds, crd)
	}
	return slices.Clip(crds)
}

// deletion is one Delete call made through the counting client: what went,
// and how Kubernetes was asked to propagate it.
type deletion struct {
	kind        string
	name        string
	propagation metav1.DeletionPropagation
}

// writeCounter counts every call made through a client that reaches etcd as a
// create, update, patch or delete, on the main resource and on subresources;
// the deletions it records with their propagation policy.
type writeCounter struct {
	writes  int
	deletes []deletion
	funcs   interceptor.Funcs
}

// deletedPods returns the names of the Pods the counter recorded as deleted,
// in the order they were deleted.
func (w *writeCounter) deletedPods() []string {
	var names []string
	for _, d := range w.deletes {
		if d.kind == "*v1.Pod" {
			names = append(names, d.name)
		}
	}
	return names
}

func newWriteCounter() *writeCounter {
	w := &writeCounter{}
	count := func(err error) error {
		w.writes++
		return err
	}
	w.funcs = interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			return count(c.Create(ctx, obj, opts...))
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			return count(c.Update(ctx, obj, opts...))
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			return count(c.Patch(ctx, obj, patch, opts...))
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			options := &client.DeleteOptions{}
			for _, opt := range opts {
				opt.ApplyToDelete(options)
			}
			propagation := metav1.DeletionPropagation("")
			if options.PropagationPolicy != nil {
				propagation = *options.PropagationPolicy
			}
			w.deletes = append(w.deletes, deletion{kind: fmt.Sprintf("%T", obj), name: obj.GetName(), propagation: propagation})
			return count(c.Delete(ctx, obj, opts...))
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, subResource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			return count(c.SubResource(subResource).Update(ctx, obj, opts...))
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			return count(c.SubResource(subResource).Patch(ctx, obj, patch, opts...))
		},
	}
	return w
}

// newClient returns a client talking straight to the envtest API server, so
// every read sees the writes that precede it. counter, when given, counts its
// writes.
func newClient(t *testing.T, counter *writeCounter) client.Client {
	t.Helper()
	if counter == nil {
		return newDirectClient(t, interceptor.Funcs{})
	}
	return newDirectClient(t, counter.funcs)
}

// newDirectClient returns a client talking straight to the envtest API
// server with funcs in front of it, and next to the API server the one every
// list by the cluster label index needs on its way out:
// clusterLabelIndexAsLabel.
func newDirectClient(t *testing.T, funcs interceptor.Funcs) client.WithWatch {
	t.Helper()
	c, err := client.NewWithWatch(testCfg, client.Options{Scheme: etcdScheme})
	if err != nil {
		t.Fatalf("creating client: %v", err)
	}
	return interceptor.NewClient(clusterLabelIndexAsLabel(c), funcs)
}

// clusterLabelIndexAsLabel wraps a client talking straight to the API server
// so that a list selecting the cluster label index, the field selector the
// cluster reconciler lists EtcdMembers and Pods with and the cache of a
// manager serves, is asked as a list by that label: the API server refuses a
// field selector on a label. The field alone moves, with its key and value;
// every other field selector goes out as it is, spec.cluster of EtcdSnapshot
// among them, which the API server answers through the selectable field of
// the CRD.
func clusterLabelIndexAsLabel(c client.WithWatch) client.WithWatch {
	return interceptor.NewClient(c, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			translated, err := clusterLabelAsLabelSelector(opts)
			if err != nil {
				return err
			}
			return c.List(ctx, list, translated...)
		},
	})
}

// clusterLabelAsLabelSelector returns the options of a list with an exact
// match on the cluster label moved from its field selector to its label
// selector, every other field requirement and option kept. Options without
// such a match come back as they are.
func clusterLabelAsLabelSelector(opts []client.ListOption) ([]client.ListOption, error) {
	var options client.ListOptions
	for _, opt := range opts {
		opt.ApplyToList(&options)
	}
	if options.FieldSelector == nil {
		return opts, nil
	}
	name, exact := options.FieldSelector.RequiresExactMatch(etcdv1alpha1.EtcdClusterLabel)
	if !exact {
		return opts, nil
	}
	// A term transformed to nothing is dropped from the selector.
	others, err := options.FieldSelector.Transform(func(field, value string) (string, string, error) {
		if field == etcdv1alpha1.EtcdClusterLabel {
			return "", "", nil
		}
		return field, value, nil
	})
	if err != nil {
		return nil, err
	}
	requirement, err := labels.NewRequirement(etcdv1alpha1.EtcdClusterLabel, selection.Equals, []string{name})
	if err != nil {
		return nil, err
	}
	options.FieldSelector = nil
	if !others.Empty() {
		options.FieldSelector = others
	}
	if options.LabelSelector == nil {
		options.LabelSelector = labels.Everything()
	}
	options.LabelSelector = options.LabelSelector.Add(*requirement)
	return []client.ListOption{&options}, nil
}

// maxObjectName is the length the name of a test's objects must fit in: an
// EtcdCluster name is at most 53 characters.
const maxObjectName = 53

// objectName returns a name valid for an EtcdCluster, unique to the test that
// asks for it: its own name, with subtests telling them apart, reduced to the
// characters a name allows.
func objectName(t *testing.T) string {
	t.Helper()
	name := []byte(strings.ToLower(t.Name()))
	for i, c := range name {
		isAlnum := c >= 'a' && c <= 'z' || c >= '0' && c <= '9'
		if !isAlnum && c != '-' {
			name[i] = '-'
		}
	}
	// The subtest is the telling part of a long name, so the start gives way.
	if len(name) > maxObjectName {
		name = name[len(name)-maxObjectName:]
	}
	return strings.Trim(string(name), "-")
}

// namespaceSeq tells the namespaces of one process apart: envtest has no
// namespace controller, so a namespace is never retired, and a test run again
// (go test -count) needs one of its own.
var namespaceSeq atomic.Uint64

// newNamespace creates a namespace unique to the test that asks for it, and
// returns its name.
func newNamespace(t *testing.T, c client.Client) string {
	t.Helper()
	name := fmt.Sprintf("%s-%08x", objectName(t), namespaceSeq.Add(1))
	if err := c.Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}); err != nil {
		t.Fatalf("creating namespace %s: %v", name, err)
	}
	return name
}

// withClusterDefaults fills in the spec fields every cluster of the tests
// carries unless the spec names its own: the repository, the data claim
// template and a Pod template with the etcd container.
func withClusterDefaults(t *testing.T, spec string) string {
	t.Helper()
	var parsed map[string]any
	if err := json.Unmarshal([]byte(spec), &parsed); err != nil {
		t.Fatalf("test bug: spec %q is not JSON: %v", spec, err)
	}
	if _, ok := parsed["repository"]; !ok {
		parsed["repository"] = EtcdImageRepository
	}
	if _, ok := parsed["volumeClaimTemplates"]; !ok {
		parsed["volumeClaimTemplates"] = []any{map[string]any{
			"name": "data",
			"spec": map[string]any{
				"accessModes": []any{"ReadWriteOnce"},
				"resources":   map[string]any{"requests": map[string]any{"storage": "1Gi"}},
			},
		}}
	}
	if _, ok := parsed["podTemplate"]; !ok {
		parsed["podTemplate"] = map[string]any{
			"spec": map[string]any{"containers": []any{map[string]any{"name": "etcd"}}},
		}
	}
	out, err := json.Marshal(parsed)
	if err != nil {
		t.Fatalf("test bug: encoding the spec %q: %v", spec, err)
	}
	return string(out)
}

// newClusterUnstructured builds an EtcdCluster from spec with the fields
// every test cluster carries unless the spec names them: repository, the data
// claim template and a Pod template with the etcd container.
func newClusterUnstructured(t *testing.T, namespace, name, spec string) *unstructured.Unstructured {
	t.Helper()
	return newUnstructured(t, "EtcdCluster", namespace, name, withClusterDefaults(t, spec))
}

// invalidFields returns the fields an admission error blames, failing the test
// when the error is not an Invalid one.
func invalidFields(t *testing.T, err error) []string {
	t.Helper()
	if !apierrors.IsInvalid(err) {
		t.Fatalf("expected an Invalid admission error, got %v", err)
	}
	var fields []string
	for _, cause := range err.(apierrors.APIStatus).Status().Details.Causes {
		fields = append(fields, cause.Field)
	}
	return fields
}

// unstructuredOf returns an unstructured object of the kind with nothing but
// its identity, in the namespace: fit as the target of a Get.
func unstructuredOf(kind, namespace, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": etcdv1alpha1.GroupVersion.String(),
		"kind":       kind,
		"metadata":   map[string]any{"name": name, "namespace": namespace},
	}}
}

// newUnstructured builds an object of the kind with the given JSON spec. The
// API server is the one to judge it: nothing is validated on the client side.
func newUnstructured(t *testing.T, kind, namespace, name, spec string) *unstructured.Unstructured {
	t.Helper()
	object := unstructuredOf(kind, namespace, name)
	var parsed map[string]any
	if err := json.Unmarshal([]byte(spec), &parsed); err != nil {
		t.Fatalf("test bug: spec %q is not JSON: %v", spec, err)
	}
	object.Object["spec"] = parsed
	return object
}

// servedCRD returns the CRD called name, such as etcdclusters.etcd.crochee.io, as the
// control plane serves it.
func servedCRD(t *testing.T, name string) *apiextensionsv1.CustomResourceDefinition {
	t.Helper()
	schemeWithCRDs := runtime.NewScheme()
	if err := apiextensionsv1.AddToScheme(schemeWithCRDs); err != nil {
		t.Fatalf("building a scheme: %v", err)
	}
	c, err := client.New(testCfg, client.Options{Scheme: schemeWithCRDs})
	if err != nil {
		t.Fatalf("creating client: %v", err)
	}
	crd := &apiextensionsv1.CustomResourceDefinition{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: name}, crd); err != nil {
		t.Fatalf("reading the CRD %s: %v", name, err)
	}
	return crd
}
