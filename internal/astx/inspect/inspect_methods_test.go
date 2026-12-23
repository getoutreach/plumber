// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: Tests that Inspect keeps unexported types and the doc annotations of functions and methods.

package inspect

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/getoutreach/plumber/query/model"
	"github.com/samber/lo"
	"gotest.tools/v3/assert"
)

func TestInspect_MethodAnnotations(t *testing.T) {
	dir, err := filepath.Abs(filepath.Join("testdata", "methods"))
	assert.NilError(t, err)
	assert.NilError(t, os.MkdirAll(dir, 0o755))
	t.Cleanup(func() { os.RemoveAll(filepath.Join("testdata", "methods")) })

	src := `package methods

type queryResolver struct{}

// Find is the resolver for the find field.
//
// graphql:resolver resolver="Article" action="find"
func (r *queryResolver) Find(id string) (string, error) { return id, nil }

// Plain has no annotation.
func (r *queryResolver) Plain() {}

// Helper is a function.
//
// is:helper
func Helper() {}
`
	file := filepath.Join(dir, "methods.go")
	assert.NilError(t, os.WriteFile(file, []byte(src), 0o600))
	pkgs, err := Inspect([]string{file}, dir)
	assert.NilError(t, err)
	pkg := pkgs[0]

	resolver, ok := lo.Find(pkg.Types, func(tp *model.Type) bool { return tp.Name == "queryResolver" })
	assert.Assert(t, ok, "unexported types must be inspected")
	methods := map[string]*model.Function{}
	for _, m := range resolver.Struct.Methods {
		methods[m.Name] = m
	}
	ann := methods["Find"].Annotations.Find("graphql:resolver")
	assert.Assert(t, ann != nil)
	assert.Equal(t, ann.NamedArgs["action"], "find")
	assert.Equal(t, len(methods["Plain"].Annotations), 0)
	assert.Equal(t, methods["Plain"].Doc, "Plain has no annotation.\n")

	helper, ok := lo.Find(pkg.Functions, func(f *model.Function) bool { return f.Name == "Helper" })
	assert.Assert(t, ok)
	assert.Assert(t, helper.Annotations.Find("is:helper") != nil)
}
