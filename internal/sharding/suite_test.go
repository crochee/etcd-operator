package sharding

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
)

// One control plane serves the whole package, in the test binary of this
// package alone: `go test` gives every package a process of its own, so it
// shares nothing with the one of internal/etcd. Starting it is the expensive
// part of envtest, and every test works on objects named after itself. It
// needs no CRD: the package talks to nothing but Leases.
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

	testEnv = &envtest.Environment{}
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
const guardEnv = "ETCD_OPERATOR_SHARDING_TEST_GUARD"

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

// newClient returns a client talking straight to the envtest API server, so
// every read sees the writes that precede it.
func newClient(t *testing.T) client.Client {
	t.Helper()
	c, err := client.New(testCfg, client.Options{Scheme: scheme.Scheme})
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
