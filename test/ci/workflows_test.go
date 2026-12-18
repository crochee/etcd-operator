package ci

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

// TestWorkflowsReferenceExistingTargets proves the CI workflows parse and
// name only make targets that exist, so a renamed target fails here before
// it fails on a runner.
func TestWorkflowsReferenceExistingTargets(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("finding the repository root: %v", err)
	}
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
	files, err := filepath.Glob(filepath.Join(root, ".github", "workflows", "*.yml"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no workflows found: %v", err)
	}
	runMake := regexp.MustCompile(`make ([a-z][a-z0-9-]*)`)
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("reading %s: %v", file, err)
		}
		var workflow map[string]any
		if err := yaml.Unmarshal(data, &workflow); err != nil {
			t.Errorf("%s is not valid YAML: %v", filepath.Base(file), err)
		}
		for _, match := range runMake.FindAllStringSubmatch(string(data), -1) {
			target := match[1]
			if !targets[target] {
				t.Errorf("%s names make target %q, which the Makefile lacks", filepath.Base(file), target)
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
