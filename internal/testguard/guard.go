// Package testguard guards the control plane envtest of a test binary.
//
// A test that panics, a test that calls os.Exit, a timeout of `go test` and
// a kill of the test process all end it without running the code after
// m.Run(): the API server and etcd envtest started would keep running,
// holding their ports and a third of a gigabyte, until someone finds them.
// The guard is a copy of the test binary, told through an environment
// variable what to kill, that waits for the end of its standard input: the
// test process holds the other end of that pipe open for as long as it lives,
// so the end of the input is the test process dying, however it dies. It
// kills nothing that runs another command than the one it was told of, so a
// pid another process took over after the control plane ended is safe.
//
// The TestMain of a test binary that starts a control plane uses it twice,
// under a variable name of its own:
//
//	func TestMain(m *testing.M) {
//		testguard.Run(guardEnv) // a copy of the binary that is the guard ends here
//		// ... start the control plane ...
//		guard, err := testguard.Arm(guardEnv) // kept for the life of the process
//		if err != nil {
//			fmt.Fprintf(os.Stderr, "the envtest control plane has no guard: %v\n", err)
//		}
//		code := m.Run()
//		// ... stop the control plane ...
//		os.Exit(code)
//	}
package testguard

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
)

// target is a process the guard is to kill, by the pid and the command line
// it was started with: it kills nothing that runs another command, so a pid
// another process took over after the control plane ended is safe.
type target struct {
	Pid     int    `json:"pid"`
	Command string `json:"command"`
}

// Run ends this process as the guard of a control plane when envVar, in its
// environment, says what to kill: it is then a copy of the test binary that
// the TestMain of another process started, and it never returns. A test
// binary that is no guard returns at once and goes on being one; its TestMain
// calls Run before anything else.
func Run(envVar string) {
	spec, set := os.LookupEnv(envVar)
	if !set {
		return
	}
	// An interrupt that stops the tests must not stop the guard before it has
	// cleaned up after them.
	signal.Ignore(os.Interrupt, syscall.SIGTERM)
	os.Exit(run(os.Stdin, spec))
}

// Guard is the guard of the control plane a test binary started, for as long
// as the TestMain keeps it: it holds the write end of the guard's input, and
// were the Guard dropped the garbage collector would close it, which ends
// the guard's wait and has it kill the control plane at once. A variable of
// the TestMain keeps it for the life of the process.
type Guard struct {
	input *os.File
}

// Arm starts the guard of the control plane this process started: the
// processes of the API server and etcd, which are its children. The guard
// kills them once this process is gone, however it goes.
func Arm(envVar string) (*Guard, error) {
	targets, err := children()
	if err != nil {
		return nil, err
	}
	if len(targets) == 0 {
		return nil, errors.New("no API server or etcd runs as a child of this process")
	}
	self, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("finding this test binary: %w", err)
	}
	spec, err := json.Marshal(targets)
	if err != nil {
		return nil, fmt.Errorf("encoding what the guard is told of: %w", err)
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("opening the input of the guard: %w", err)
	}
	// No output: the guard must not hold the pipe `go test` reads this
	// process's output from open after this process ends.
	guard := exec.Command(self)
	guard.Env = append(os.Environ(), envVar+"="+string(spec))
	guard.Stdin = reader
	if err := guard.Start(); err != nil {
		_ = reader.Close()
		_ = writer.Close()
		return nil, fmt.Errorf("starting the guard: %w", err)
	}
	_ = reader.Close()
	return &Guard{input: writer}, nil
}

// children returns the processes this one started for the control plane: its
// children that run the API server or etcd, with the command line each runs.
// It reads them from ps, which is the one tool that lists processes with
// their parents on every system this suite runs on; without it there is
// nothing to tell the guard of, and that is reported.
func children() ([]target, error) {
	out, err := exec.Command("ps", "-ww", "-axo", "pid=,ppid=,args=").Output()
	if err != nil {
		return nil, fmt.Errorf("listing the processes: %w", err)
	}
	self := os.Getpid()
	var targets []target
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
		targets = append(targets, target{Pid: pid, Command: strings.Join(fields[2:], " ")})
	}
	return targets, nil
}

// run is the guard: it waits for the end of its input, which is the process
// that started it dying, and then kills every process it was told of that
// still runs the command it was told of. It ends with 1, killing nothing,
// when what it is told of is not something it can read.
func run(input io.Reader, spec string) int {
	var targets []target
	if err := json.Unmarshal([]byte(spec), &targets); err != nil {
		return 1
	}
	_, _ = io.Copy(io.Discard, input)
	for _, target := range targets {
		kill(target)
	}
	return 0
}

// kill kills the process of target and reports whether it did: only while
// the process runs the command line the guard was told of.
func kill(target target) bool {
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
