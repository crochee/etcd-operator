package testguard

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"

	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// ControlPlane is the one envtest control plane of a test binary: it starts at
// its first use, so a test that reads no API object never starts one and needs
// no KUBEBUILDER_ASSETS, and its API server and etcd are guarded for as long
// as the process lives.
type ControlPlane struct {
	guardEnv string
	newEnv   func() *envtest.Environment
	once     sync.Once
	err      error
	env      *envtest.Environment
	cfg      *rest.Config
	// guard holds the write end of the guard's input for the life of the
	// process; dropping it would end the guard's wait.
	guard *Guard
}

// NewControlPlane returns the control plane of a test binary, built by newEnv
// the first time Config asks for it. newEnv must not start envtest.
func NewControlPlane(guardEnv string, newEnv func() *envtest.Environment) *ControlPlane {
	return &ControlPlane{guardEnv: guardEnv, newEnv: newEnv}
}

// Config starts the control plane at its first use and returns its
// configuration. It needs the binaries of the envtest assets.
func (c *ControlPlane) Config(t *testing.T) *rest.Config {
	t.Helper()
	c.once.Do(func() {
		if _, set := os.LookupEnv("KUBEBUILDER_ASSETS"); !set {
			c.err = errors.New("KUBEBUILDER_ASSETS is not set; run `make test` or `make test-envtest`")
			return
		}
		c.env = c.newEnv()
		cfg, err := c.env.Start()
		if err != nil {
			c.err = fmt.Errorf("unable to start the envtest control plane: %w", err)
			return
		}
		c.cfg = cfg
		// The guard kills the API server and etcd should this process die
		// without stopping them: see testguard. It lives as long as this
		// process, which keeps a reference to it.
		if c.guard, c.err = Arm(c.guardEnv); c.err != nil {
			c.err = fmt.Errorf("the envtest control plane has no guard: %w", c.err)
		}
	})
	if c.err != nil {
		t.Fatal(c.err)
	}
	return c.cfg
}

// Stop stops the control plane when it was started.
func (c *ControlPlane) Stop() error {
	if c.env == nil {
		return nil
	}
	return c.env.Stop()
}
