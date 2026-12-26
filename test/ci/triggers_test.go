package ci

import (
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// goTestTimeout returns the minutes `make e2e` gives its go test run.
func goTestTimeout(t *testing.T) int {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(repoRoot(t), "Makefile"))
	if err != nil {
		t.Fatalf("reading the Makefile: %v", err)
	}
	match := regexp.MustCompile(`-timeout (\d+)m`).FindSubmatch(data)
	if match == nil {
		t.Fatal("the Makefile gives no -timeout <minutes> to a go test run")
	}
	minutes, err := strconv.Atoi(string(match[1]))
	if err != nil {
		t.Fatalf("the go test timeout %q is not a number of minutes: %v", match[1], err)
	}
	return minutes
}

// triggersOf returns what triggers a workflow. Under YAML 1.1 the bare key
// `on` is the boolean `true`, which is the key sigs.k8s.io/yaml hands over.
func triggersOf(workflow map[string]any) map[string]any {
	for _, key := range []string{"on", "true"} {
		if triggers, ok := workflow[key].(map[string]any); ok {
			return triggers
		}
	}
	return nil
}

// stringsOf returns the strings of a parsed list.
func stringsOf(value any) []string {
	items, _ := value.([]any)
	list := make([]string, 0, len(items))
	for _, item := range items {
		if text, ok := item.(string); ok {
			list = append(list, text)
		}
	}
	return list
}

// TestTheEndToEndRunsOnMasterPushesAndIsCallable proves a push to master
// runs the end-to-end and another workflow can call it, so master is always
// releasable and a tag reaches it once, through the release workflow.
func TestTheEndToEndRunsOnMasterPushesAndIsCallable(t *testing.T) {
	e2e, ok := loadWorkflows(t)["e2e.yml"]
	if !ok {
		t.Fatal("e2e.yml is missing")
	}
	triggers := triggersOf(e2e)
	if got := slices.Sorted(maps.Keys(triggers)); !slices.Equal(got, []string{"pull_request", "push", "workflow_call"}) {
		t.Errorf("e2e.yml is triggered by %v, want exactly [pull_request push workflow_call]: a tag must reach the end-to-end once, through the release workflow", got)
	}
	pullRequest, _ := triggers["pull_request"].(map[string]any)
	pullPaths := stringsOf(pullRequest["paths"])
	if !slices.Contains(pullPaths, "internal/**") || !slices.Contains(pullPaths, "Makefile") {
		t.Errorf("pull_request paths are %v, want internal/** and Makefile among them", pullPaths)
	}
	push, _ := triggers["push"].(map[string]any)
	if got := stringsOf(push["branches"]); !slices.Equal(got, []string{"master"}) {
		t.Errorf("push branches are %v, want [master]", got)
	}
	if got := stringsOf(push["paths"]); !slices.Equal(got, pullPaths) {
		t.Errorf("push paths are %v, want the pull_request ones %v", got, pullPaths)
	}
	if _, ok := push["tags"]; ok {
		t.Error("push filters by tags: a tag must reach the end-to-end only through the release workflow")
	}
	// The job must outlive the go test run it waits for, or the runner kills
	// the job before the test reports what it was waiting for.
	want := float64(goTestTimeout(t) + 5)
	for id, job := range jobsOf(e2e) {
		if timeout, _ := job["timeout-minutes"].(float64); timeout < want {
			t.Errorf("e2e.yml job %q times out after %v minutes, want at least %v: the job must outlive the go test timeout of make e2e", id, job["timeout-minutes"], want)
		}
		dumped, uploaded := -1, -1
		for i, step := range stepsOf(job) {
			uses, _ := step["uses"].(string)
			run, _ := step["run"].(string)
			condition, _ := step["if"].(string)
			with, _ := step["with"].(map[string]any)
			path, _ := with["path"].(string)
			if condition == "failure()" && strings.Contains(run, "deploy/kind/dump.sh") {
				dumped = i
			}
			if strings.HasPrefix(uses, "actions/upload-artifact@") && path == "bin/" && (condition == "failure()" || condition == "always()") {
				uploaded = i
			}
		}
		if dumped < 0 {
			t.Errorf("e2e.yml job %q has no step that runs deploy/kind/dump.sh on failure: a failed run would say nothing about the cluster it left", id)
		}
		if uploaded < 0 {
			t.Errorf("e2e.yml job %q has no step that uploads bin/ on failure: the logs of a failed run would be lost", id)
		}
		if dumped >= 0 && uploaded >= 0 && uploaded < dumped {
			t.Errorf("e2e.yml job %q uploads bin/ at step %d, before the dump at step %d: the dump would never be uploaded", id, uploaded+1, dumped+1)
		}
	}
}
