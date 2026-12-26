package ci

import (
	"maps"
	"slices"
	"strings"
	"testing"
)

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
	for id, job := range jobsOf(e2e) {
		if timeout, _ := job["timeout-minutes"].(float64); timeout != 45 {
			t.Errorf("e2e.yml job %q times out after %v minutes, want 45", id, job["timeout-minutes"])
		}
		uploaded := false
		for _, step := range stepsOf(job) {
			uses, _ := step["uses"].(string)
			condition, _ := step["if"].(string)
			with, _ := step["with"].(map[string]any)
			path, _ := with["path"].(string)
			if strings.HasPrefix(uses, "actions/upload-artifact@") && path == "bin/" && (condition == "failure()" || condition == "always()") {
				uploaded = true
			}
		}
		if !uploaded {
			t.Errorf("e2e.yml job %q has no step that uploads bin/ on failure: the logs of a failed run would be lost", id)
		}
	}
}
