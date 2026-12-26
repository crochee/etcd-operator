package testguard

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"
)

// The rules of the guard, on processes of the test itself: it kills exactly
// the processes it was told of, only while each still runs the command it was
// told of, and only once the process that started it is gone.

func TestTheGuardKillsOnlyWhatItWasToldTo(t *testing.T) {
	victim, bystander := startSleeper(t, "300"), startSleeper(t, "301")
	told := commandLineOf(t, victim.Cmd)

	if !kill(target{Pid: victim.Process.Pid, Command: told}) {
		t.Fatalf("the guard did not kill the process %d running %q", victim.Process.Pid, told)
	}
	if !victim.gone(5 * time.Second) {
		t.Errorf("the process the guard was told of still runs")
	}
	if kill(target{Pid: bystander.Process.Pid, Command: "sleep 999"}) {
		t.Errorf("the guard killed the process %d, which runs %q and not what it was told of",
			bystander.Process.Pid, commandLineOf(t, bystander.Cmd))
	}
	if bystander.gone(time.Second) {
		t.Errorf("the process the guard was not told of is gone")
	}
	// A pid nothing runs is nothing to kill.
	if kill(target{Pid: victim.Process.Pid, Command: told}) {
		t.Errorf("the guard reported killing a process that is gone")
	}
}

// TestTheGuardActsWhenItsStandardInputEnds kills nothing while this process
// holds the guard's input open, and the process it was told of once the
// input ends.
func TestTheGuardActsWhenItsStandardInputEnds(t *testing.T) {
	victim := startSleeper(t, "300")
	spec, err := json.Marshal([]target{{Pid: victim.Process.Pid, Command: commandLineOf(t, victim.Cmd)}})
	if err != nil {
		t.Fatalf("encoding what the guard is told of: %v", err)
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("opening the input of the guard: %v", err)
	}
	ended := make(chan int, 1)
	go func() { ended <- run(reader, string(spec)) }()

	select {
	case code := <-ended:
		t.Fatalf("the guard ended with %d while its input was open", code)
	case <-time.After(300 * time.Millisecond):
	}
	if victim.gone(time.Second) {
		t.Fatalf("the guard killed the process it was told of before its input ended")
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("ending the input of the guard: %v", err)
	}
	select {
	case code := <-ended:
		if code != 0 {
			t.Errorf("the guard ended with %d", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("the guard did not end after its input did")
	}
	if !victim.gone(5 * time.Second) {
		t.Errorf("the process the guard was told of still runs after its input ended")
	}
}

// TestTheGuardIsToldOfTheAPIServerAndEtcdAmongTheChildren is what the guard
// is told of: the children of this process that run the API server or the
// etcd of the assets, and nothing else this process started.
func TestTheGuardIsToldOfTheAPIServerAndEtcdAmongTheChildren(t *testing.T) {
	sleep, err := exec.LookPath("sleep")
	if err != nil {
		t.Skipf("no sleep to stand in for a process of the control plane: %v", err)
	}
	etcd := filepath.Join(t.TempDir(), "etcd")
	if err := os.Symlink(sleep, etcd); err != nil {
		t.Skipf("no symlink to stand in for the etcd of the assets: %v", err)
	}
	standingIn := startProcess(t, etcd, "300")
	bystander := startSleeper(t, "301")

	targets, err := children()
	if err != nil {
		t.Fatalf("finding what the guard is told of: %v", err)
	}
	var found []target
	for _, target := range targets {
		if target.Pid == bystander.Process.Pid {
			t.Errorf("the guard is told of the process %d, which is not the API server or etcd", target.Pid)
		}
		if target.Pid == standingIn.Process.Pid {
			found = append(found, target)
		}
	}
	if len(found) != 1 {
		t.Fatalf("the guard is told of the process running %s %d times, want once: %v", etcd, len(found), targets)
	}
	if want := etcd + " 300"; found[0].Command != want {
		t.Errorf("the guard is told of the command %q, want %q", found[0].Command, want)
	}
}

// TestTheGuardRefusesWhatItCannotRead ends the guard at once when what it
// is told of is not what it guards: nothing is killed for a spec it cannot
// decode.
func TestTheGuardRefusesWhatItCannotRead(t *testing.T) {
	victim := startSleeper(t, "300")
	if code := run(closedReader{}, "{not json"); code == 0 {
		t.Errorf("the guard ended with 0 over a spec it cannot decode")
	}
	if victim.gone(time.Second) {
		t.Errorf("the guard killed a process over a spec it cannot decode")
	}
}

// closedReader is an input that ended at once.
type closedReader struct{}

func (closedReader) Read([]byte) (int, error) { return 0, os.ErrClosed }

// sleeper is a process of the test that does nothing, standing in for a
// process of the control plane.
type sleeper struct {
	*exec.Cmd
	exited chan struct{}
}

// startSleeper starts `sleep seconds` and returns it; the test kills it when
// it ends. A system without sleep skips the test.
func startSleeper(t *testing.T, seconds string) *sleeper {
	t.Helper()
	if _, err := exec.LookPath("sleep"); err != nil {
		t.Skipf("no sleep to stand in for a process of the control plane: %v", err)
	}
	return startProcess(t, "sleep", seconds)
}

// startProcess starts name with args and returns it; the test kills it when
// it ends.
func startProcess(t *testing.T, name string, args ...string) *sleeper {
	t.Helper()
	cmd := exec.Command(name, args...)
	if err := cmd.Start(); err != nil {
		t.Skipf("cannot start %s to stand in for a process of the control plane: %v", name, err)
	}
	s := &sleeper{Cmd: cmd, exited: make(chan struct{})}
	go func() {
		_ = cmd.Wait()
		close(s.exited)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-s.exited
	})
	// A process that has just been forked shows the command line of this
	// process until it has exec'd: a reader that asks for any command line is
	// answered before the process runs its own, so wait for that one.
	want := strings.Join(cmd.Args, " ")
	if err := wait.PollUntilContextTimeout(t.Context(), 10*time.Millisecond, 2*time.Second, true,
		func(context.Context) (bool, error) {
			line, running := commandLine(cmd.Process.Pid)
			return running && line == want, nil
		}); err != nil {
		select {
		case <-s.exited:
			t.Fatalf("the process %d ended at once: %v", cmd.Process.Pid, cmd.ProcessState)
		default:
			t.Fatalf("the process %d does not run %q", cmd.Process.Pid, want)
		}
	}
	return s
}

// gone reports whether the process ended within timeout.
func (s *sleeper) gone(timeout time.Duration) bool {
	select {
	case <-s.exited:
		return true
	case <-time.After(timeout):
		return false
	}
}

// commandLineOf returns the command line the process of cmd runs now.
func commandLineOf(t *testing.T, cmd *exec.Cmd) string {
	t.Helper()
	line, ok := commandLine(cmd.Process.Pid)
	if !ok {
		t.Fatalf("the process %d runs no command line", cmd.Process.Pid)
	}
	return line
}
