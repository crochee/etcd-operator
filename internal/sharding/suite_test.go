package sharding

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/crochee/etcd-operator/internal/testguard"
)

// One control plane serves the whole package, in the test binary of this
// package alone: `go test` gives every package a process of its own, so it
// shares nothing with the one of internal/etcd. Starting it is the expensive
// part of envtest, and every test works on objects named after itself. It
// needs no CRD: the package talks to nothing but Leases.
var testEnv *envtest.Environment
var testCfg *rest.Config

var controlPlaneOnce sync.Once
var controlPlaneErr error

// guardEnv names the variable that tells a copy of this binary it is the
// guard of the control plane, and what it guards; guard is the one this
// process started, kept for the life of the process.
const guardEnv = "ETCD_OPERATOR_SHARDING_TEST_GUARD"

var guard *testguard.Guard

func TestMain(m *testing.M) {
	// A copy of this binary that guards the control plane of the process
	// that started it ends here.
	testguard.Run(guardEnv)
	logf.SetLogger(zap.New(zap.WriteTo(os.Stderr), zap.UseDevMode(true)))
	code := m.Run()
	if testEnv != nil {
		if err := testEnv.Stop(); err != nil {
			fmt.Fprintf(os.Stderr, "unable to stop the envtest control plane: %v\n", err)
			code = 1
		}
	}
	os.Exit(code)
}

// controlPlane starts the one control plane of the package at its first use
// and returns its configuration: a test that reads no API object never starts
// it and needs no KUBEBUILDER_ASSETS.
func controlPlane(t *testing.T) *rest.Config {
	t.Helper()
	controlPlaneOnce.Do(func() {
		if _, set := os.LookupEnv("KUBEBUILDER_ASSETS"); !set {
			controlPlaneErr = errors.New("KUBEBUILDER_ASSETS is not set; run `make test` or `make test-envtest`")
			return
		}
		testEnv = &envtest.Environment{}
		cfg, err := testEnv.Start()
		if err != nil {
			controlPlaneErr = fmt.Errorf("unable to start the envtest control plane: %w", err)
			return
		}
		testCfg = cfg
		// The guard kills the API server and etcd should this process die
		// without stopping them: see testguard. It lives as long as this
		// process, which keeps a reference to it.
		if guard, controlPlaneErr = testguard.Arm(guardEnv); controlPlaneErr != nil {
			controlPlaneErr = fmt.Errorf("the envtest control plane has no guard: %w", controlPlaneErr)
		}
	})
	if controlPlaneErr != nil {
		t.Fatal(controlPlaneErr)
	}
	return testCfg
}

// newClient returns a client talking straight to the envtest API server, so
// every read sees the writes that precede it.
func newClient(t *testing.T) client.Client {
	t.Helper()
	c, err := client.New(controlPlane(t), client.Options{Scheme: scheme.Scheme})
	if err != nil {
		t.Fatalf("creating client: %v", err)
	}
	return c
}

// objectName returns a name unique to the test that asks for it: its own
// name, with subtests telling them apart, reduced to the characters a name
// allows.
func objectName(t *testing.T) string {
	t.Helper()
	name := []byte(strings.ToLower(t.Name()))
	for i, c := range name {
		isAlnum := c >= 'a' && c <= 'z' || c >= '0' && c <= '9'
		if !isAlnum && c != '-' {
			name[i] = '-'
		}
	}
	return strings.Trim(string(name), "-")
}

// namespaceSeq tells the namespaces of one process apart: envtest has no
// namespace controller, so a namespace is never retired, and a test run again
// (go test -count) needs one of its own.
var namespaceSeq atomic.Uint64

// newNamespace creates a namespace unique to the test that asks for it, and
// returns its name.
func newNamespace(t *testing.T) string {
	t.Helper()
	name := fmt.Sprintf("%s-%08x", objectName(t), namespaceSeq.Add(1))
	if err := newClient(t).Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}); err != nil {
		t.Fatalf("creating namespace %s: %v", name, err)
	}
	return name
}
