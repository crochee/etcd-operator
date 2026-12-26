package ci

import (
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

// repoRoot returns the path of the repository the tests run in, found from
// this file so that nothing depends on the working directory.
func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("finding this file")
	}
	return filepath.Join(filepath.Dir(file), "..", "..")
}

// loadWorkflows reads every .github/workflows/*.yml and returns each parsed,
// keyed by its file name.
func loadWorkflows(t *testing.T) map[string]map[string]any {
	t.Helper()
	root := repoRoot(t)
	files, err := filepath.Glob(filepath.Join(root, ".github", "workflows", "*.yml"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no workflows found: %v", err)
	}
	workflows := make(map[string]map[string]any, len(files))
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("reading %s: %v", file, err)
		}
		var workflow map[string]any
		if err := yaml.Unmarshal(data, &workflow); err != nil {
			t.Fatalf("%s is not valid YAML: %v", filepath.Base(file), err)
		}
		workflows[filepath.Base(file)] = workflow
	}
	return workflows
}

// jobsOf returns the jobs of a workflow by id.
func jobsOf(workflow map[string]any) map[string]map[string]any {
	jobs, _ := workflow["jobs"].(map[string]any)
	byID := make(map[string]map[string]any, len(jobs))
	for id, job := range jobs {
		if job, ok := job.(map[string]any); ok {
			byID[id] = job
		}
	}
	return byID
}

// stepsOf returns the steps of a job in their order.
func stepsOf(job map[string]any) []map[string]any {
	items, _ := job["steps"].([]any)
	steps := make([]map[string]any, 0, len(items))
	for _, item := range items {
		if step, ok := item.(map[string]any); ok {
			steps = append(steps, step)
		}
	}
	return steps
}

// TestWorkflowsReferenceExistingTargets proves the CI workflows parse and
// name only make targets that exist, so a renamed target fails here before
// it fails on a runner.
func TestWorkflowsReferenceExistingTargets(t *testing.T) {
	root := repoRoot(t)
	makefile, err := os.ReadFile(filepath.Join(root, "Makefile"))
	if err != nil {
		t.Fatalf("reading the Makefile: %v", err)
	}
	targets := map[string]bool{}
	for _, line := range strings.Split(string(makefile), "\n") {
		if name, _, ok := strings.Cut(line, ":"); ok && !strings.HasPrefix(line, "\t") && !strings.HasPrefix(line, "#") {
			for _, target := range strings.Fields(name) {
				targets[target] = true
			}
		}
	}
	runMake := regexp.MustCompile(`make ([a-z][a-z0-9-]*)`)
	for name, workflow := range loadWorkflows(t) {
		for id, job := range jobsOf(workflow) {
			for _, step := range stepsOf(job) {
				run, _ := step["run"].(string)
				for _, match := range runMake.FindAllStringSubmatch(run, -1) {
					if !targets[match[1]] {
						t.Errorf("%s job %q names make target %q, which the Makefile lacks", name, id, match[1])
					}
				}
			}
		}
	}
	seeds := []string{"api", "config", "controller", "internal", "test"}
	for _, seed := range seeds {
		if _, err := os.Stat(filepath.Join(root, seed)); err != nil {
			t.Errorf("workflow path seed %q is missing: %v", seed, err)
		}
	}
}

// TestWorkflowsPinActionsToCommits proves every action the workflows use is
// named by its commit, never by a tag that can be moved.
func TestWorkflowsPinActionsToCommits(t *testing.T) {
	commit := regexp.MustCompile(`@[0-9a-f]{40}$`)
	// A local reusable workflow (./...) carries no reference to pin.
	pinned := func(uses string) bool { return strings.HasPrefix(uses, "./") || commit.MatchString(uses) }
	for name, workflow := range loadWorkflows(t) {
		for id, job := range jobsOf(workflow) {
			if uses, _ := job["uses"].(string); uses != "" && !pinned(uses) {
				t.Errorf("%s job %q uses %q, which is not a commit", name, id, uses)
			}
			for i, step := range stepsOf(job) {
				if uses, _ := step["uses"].(string); uses != "" && !pinned(uses) {
					t.Errorf("%s job %q step %d uses %q, which is not a commit", name, id, i+1, uses)
				}
			}
		}
	}
}
