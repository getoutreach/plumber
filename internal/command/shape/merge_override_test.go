// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: Tests for the @overridden destination annotation, verifying that inplace merge
// leaves annotated root-level functions, methods, variables, constants and types untouched.

package shape

import (
	"strings"
	"testing"
)

// TestMergeOverridden_SkipsAnnotatedDestination verifies that every root-level entity kind
// annotated with @overridden in the destination is left untouched by Merge.
func TestMergeOverridden_SkipsAnnotatedDestination(t *testing.T) {
	tests := []struct {
		name      string
		existing  string
		generated string
	}{
		{
			name: "func",
			existing: `package PKG

// Build builds.
//
// @overridden
func Build(a int) int {
	return a
}
`,
			generated: `package PKG

// Build is generated.
func Build(a int, b string) int {
	x := 1
	return x
}
`,
		},
		{
			name: "method",
			existing: `package PKG

type Container struct{}

// @overridden
func (c *Container) Define() {
}
`,
			generated: `package PKG

// Define is generated.
func (c *Container) Define(name string) {
	println(name)
}
`,
		},
		{
			name: "struct",
			existing: `package PKG

// User is custom.
//
// @overridden
type User struct {
	ID string
}
`,
			generated: `package PKG

// User is generated.
type User struct {
	// ID is generated.
	ID   string
	Name string
}
`,
		},
		{
			name: "interface",
			existing: `package PKG

// @overridden
type Store interface {
	Get() string
}
`,
			generated: `package PKG

// Store is generated.
type Store interface {
	Get() string
	Put(string)
}
`,
		},
		{
			name: "named type in group",
			existing: `package PKG

type (
	// @overridden
	IDs []string
)
`,
			generated: `package PKG

// IDs is generated.
type IDs []string
`,
		},
		{
			name: "var",
			existing: `package PKG

// @overridden
var names = []string{"a"}
`,
			generated: `package PKG

// names is generated.
var names = []string{"a", "b"}
`,
		},
		{
			name: "var in group",
			existing: `package PKG

var (
	// @overridden
	names = []string{"a"}
)
`,
			generated: `package PKG

// names is generated.
var names = []string{"a", "b"}
`,
		},
		{
			name: "var group annotated as a whole",
			existing: `package PKG

// @overridden
var (
	names = []string{"a"}
)
`,
			generated: `package PKG

// names is generated.
var names = []string{"a", "b"}
`,
		},
		{
			name: "const",
			existing: `package PKG

// @overridden
const Version = "1"
`,
			generated: `package PKG

// Version is generated.
const Version = "2"
`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pkgName := "merge_overridden_" + strings.ReplaceAll(tt.name, " ", "_")
			pkg, _ := inspectVarFixture(t, pkgName, map[string]string{
				"existing.go": strings.ReplaceAll(tt.existing, "PKG", pkgName),
			})
			generated := parseGeneratedLikeInplace(t, pkg, strings.ReplaceAll(tt.generated, "PKG", pkgName))

			resultFiles, err := Merge(pkg, generated, "")
			if err != nil {
				t.Fatalf("Merge() error = %v", err)
			}
			if len(resultFiles) != 0 {
				t.Fatalf("expected @overridden destination to be left untouched, but %d file(s) were modified", len(resultFiles))
			}
		})
	}
}

// TestMergeOverridden_OnlyAnnotatedEntitySkipped verifies that @overridden protects only the
// annotated entity: other declarations from the same generated file are still merged.
func TestMergeOverridden_OnlyAnnotatedEntitySkipped(t *testing.T) {
	pkg, dir := inspectVarFixture(t, "merge_overridden_partial", map[string]string{
		"existing.go": `package merge_overridden_partial

// @overridden
func Keep() int {
	return 1
}

func Update() int {
	return 1
}
`,
	})
	generated := parseGeneratedLikeInplace(t, pkg, `package merge_overridden_partial

// Keep is generated.
func Keep() int {
	return 2
}

// Update is generated.
func Update() int {
	return 1
}
`)

	resultFiles, err := Merge(pkg, generated, "")
	if err != nil {
		t.Fatalf("Merge() error = %v", err)
	}
	out := restoreFiles(t, pkg, dir, resultFiles)["existing.go"]
	if !strings.Contains(out, "// Update is generated.") {
		t.Errorf("expected non-annotated Update to be merged, got:\n%s", out)
	}
	if strings.Contains(out, "// Keep is generated.") || strings.Contains(out, "return 2") {
		t.Errorf("expected @overridden Keep to be untouched, got:\n%s", out)
	}
}

// TestHasOverridden verifies detection of the @overridden annotation in decorations.
func TestHasOverridden(t *testing.T) {
	tests := []struct {
		name string
		decs []string
		want bool
	}{
		{name: "alone", decs: []string{"// @overridden"}, want: true},
		{name: "after prose paragraph", decs: []string{"// Foo does things.", "//", "// @overridden"}, want: true},
		{name: "mixed with prose is not an annotation", decs: []string{"// Foo does things.", "// @overridden"}, want: false},
		{name: "other annotation", decs: []string{"// generate:once"}, want: false},
		{name: "none", decs: nil, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := hasOverridden(tt.decs); got != tt.want {
				t.Errorf("hasOverridden(%v) = %v, want %v", tt.decs, got, tt.want)
			}
		})
	}
}
