// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: Tests for inplace merging of unexported types and their methods, which the
// inspect pipeline does not record in pkg.Types, and for receiver-aware method matching.

package shape

import (
	"strings"
	"testing"

	"github.com/dave/dst"
)

// countTypeDecls returns how many top-level type declarations named name exist in the package.
func countTypeDecls(t *testing.T, files []*dst.File, name string) int {
	t.Helper()
	n := 0
	for _, f := range files {
		if ts, _ := findTypeSpecInFile(f, name); ts != nil {
			n++
		}
	}
	return n
}

// countRecvMethods returns how many methods named method with receiver recv exist in files.
func countRecvMethods(files []*dst.File, recv, method string) int {
	n := 0
	for _, f := range files {
		for _, decl := range f.Decls {
			fd, ok := decl.(*dst.FuncDecl)
			if ok && fd.Name.Name == method && fd.Recv != nil && len(fd.Recv.List) > 0 && receiverTypeName(fd.Recv.List[0]) == recv {
				n++
			}
		}
	}
	return n
}

const unexportedFixture = `package merge_unexported

type Builder interface {
	Build() string
}

func NewBuilder() Builder {
	return &articleBuilder{}
}

type articleBuilder struct{}

func (b *articleBuilder) Build() string {
	custom := "kept"
	return custom
}
`

// TestMerge_UnexportedTypeAndMethodNotDuplicated reproduces the reported bug: an unexported
// struct and its method were not found in pkg.Types and were appended again on every run.
func TestMerge_UnexportedTypeAndMethodNotDuplicated(t *testing.T) {
	pkg, dir := inspectVarFixture(t, "merge_unexported", map[string]string{
		"adapter.go": unexportedFixture,
	})

	generated := parseGeneratedLikeInplace(t, pkg, `package merge_unexported

type Builder interface {
	Build() string
}

func NewBuilder() Builder {
	return &articleBuilder{}
}

// articleBuilder implements Builder.
type articleBuilder struct{}

func (b *articleBuilder) Build() string {
	return custom
}
`)
	files, err := Merge(pkg, generated, "adapter.go", MergeOption{PreferOutput: true})
	if err != nil {
		t.Fatalf("Merge() error = %v", err)
	}

	all := pkg.Package.Syntax
	if got := countTypeDecls(t, all, "articleBuilder"); got != 1 {
		t.Fatalf("expected exactly one articleBuilder type, got %d", got)
	}
	if got := countRecvMethods(all, "articleBuilder", "Build"); got != 1 {
		t.Fatalf("expected exactly one articleBuilder.Build method, got %d", got)
	}

	out := restoreFiles(t, pkg, dir, files)["adapter.go"]
	if !strings.Contains(out, `custom := "kept"`) {
		t.Fatalf("existing method body must be preserved:\n%s", out)
	}
	if !strings.Contains(out, "// articleBuilder implements Builder.") {
		t.Fatalf("generated doc must be adopted by the existing type:\n%s", out)
	}
}

// TestMerge_UnexportedIdempotent verifies repeated merges in one run do not duplicate either.
func TestMerge_UnexportedIdempotent(t *testing.T) {
	pkg, _ := inspectVarFixture(t, "merge_unexported_idempotent", map[string]string{
		"adapter.go": unexportedFixture,
	})
	src := `package merge_unexported_idempotent

type articleBuilder struct{}

func (b *articleBuilder) Build() string {
	return custom
}
`
	for i := 0; i < 2; i++ {
		if _, err := Merge(pkg, parseGeneratedLikeInplace(t, pkg, src), "adapter.go"); err != nil {
			t.Fatalf("Merge() #%d error = %v", i, err)
		}
	}
	all := pkg.Package.Syntax
	if got := countTypeDecls(t, all, "articleBuilder"); got != 1 {
		t.Fatalf("expected exactly one articleBuilder type, got %d", got)
	}
	if got := countRecvMethods(all, "articleBuilder", "Build"); got != 1 {
		t.Fatalf("expected exactly one articleBuilder.Build method, got %d", got)
	}
}

// TestMerge_SameNamedMethodsMergeIntoOwnReceiver verifies a generated method is merged into
// the method of its own receiver type, not the first declaration with the same name.
func TestMerge_SameNamedMethodsMergeIntoOwnReceiver(t *testing.T) {
	pkg, dir := inspectVarFixture(t, "merge_same_named_methods", map[string]string{
		"types.go": `package merge_same_named_methods

type first struct{}

func (f *first) Expression() string {
	return "first"
}

type second struct{}

func (s *second) Expression() string {
	return "second"
}
`,
	})

	generated := parseGeneratedLikeInplace(t, pkg, `package merge_same_named_methods

// Expression of second.
func (s *second) Expression() string {
	return "second"
}
`)
	files, err := Merge(pkg, generated, "types.go")
	if err != nil {
		t.Fatalf("Merge() error = %v", err)
	}
	all := pkg.Package.Syntax
	for _, recv := range []string{"first", "second"} {
		if got := countRecvMethods(all, recv, "Expression"); got != 1 {
			t.Fatalf("expected exactly one %s.Expression method, got %d", recv, got)
		}
	}

	out := restoreFiles(t, pkg, dir, files)["types.go"]
	firstIdx := strings.Index(out, "func (f *first) Expression")
	docIdx := strings.Index(out, "// Expression of second.")
	secondIdx := strings.Index(out, "func (s *second) Expression")
	if docIdx < 0 || docIdx < firstIdx || docIdx > secondIdx {
		t.Fatalf("doc must be merged onto second.Expression only:\n%s", out)
	}
}
