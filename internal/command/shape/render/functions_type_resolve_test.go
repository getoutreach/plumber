// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: Tests for the type_resolve template function.

package render

import (
	"bytes"
	"go/types"
	"os"
	"path/filepath"
	"testing"
	"text/template"

	"github.com/getoutreach/plumber/internal/astx"
	"github.com/getoutreach/plumber/internal/astx/inspect"
	"github.com/getoutreach/plumber/internal/render"
	"github.com/getoutreach/plumber/query/model"
	"gotest.tools/v3/assert"
)

// resolveFixture builds a package with a plain type Foo and a generic type Box[T].
func resolveFixture(t *testing.T) (pkgs model.Packages, foo, box *types.Named, fooType, boxType *model.Type) {
	t.Helper()
	gpkg := types.NewPackage("example.com/app/domain", "domain")

	foo = types.NewNamed(types.NewTypeName(0, gpkg, "Foo", nil), types.NewStruct(nil, nil), nil)

	tparam := types.NewTypeParam(types.NewTypeName(0, gpkg, "T", nil), types.Universe.Lookup("any").Type())
	box = types.NewNamed(types.NewTypeName(0, gpkg, "Box", nil), types.NewStruct(nil, nil), nil)
	box.SetTypeParams([]*types.TypeParam{tparam})

	fooType = &model.Type{Name: "Foo", Spec: model.TypeSpec{FQN: astx.FQNFromGoType(foo).String(), Type: foo}}
	boxType = &model.Type{Name: "Box", Spec: model.TypeSpec{FQN: astx.FQNFromGoType(box).String(), Type: box}}
	pkgs = model.Packages{{Path: "example.com/app/domain", Types: []*model.Type{fooType, boxType}}}
	return pkgs, foo, box, fooType, boxType
}

// specOf builds a spec for a go/types type the way the inspector does (FQN + Type).
func specOf(t types.Type) model.TypeSpec {
	return model.TypeSpec{FQN: astx.FQNFromGoType(t).String(), Type: t}
}

func TestTypeResolve(t *testing.T) {
	pkgs, foo, box, fooType, boxType := resolveFixture(t)
	resolve := typeResolve(pkgs)

	inst, err := types.Instantiate(nil, box, []types.Type{types.Typ[types.Int]}, false)
	assert.NilError(t, err)
	other := types.NewNamed(
		types.NewTypeName(0, types.NewPackage("example.com/other", "other"), "Bar", nil), types.NewStruct(nil, nil), nil)

	tests := []struct {
		name     string
		spec     model.TypeSpec
		expected *model.Type
	}{
		{name: "exact fqn", spec: model.TypeSpec{FQN: fooType.Spec.FQN}, expected: fooType},
		{name: "named", spec: specOf(foo), expected: fooType},
		{name: "pointer", spec: specOf(types.NewPointer(foo)), expected: fooType},
		{name: "pointer to pointer", spec: specOf(types.NewPointer(types.NewPointer(foo))), expected: fooType},
		{name: "generic instance", spec: specOf(inst), expected: boxType},
		{name: "slice is not dereferenced", spec: specOf(types.NewSlice(foo)), expected: nil},
		{name: "basic type", spec: specOf(types.Typ[types.String]), expected: nil},
		{name: "outside inspected packages", spec: specOf(other), expected: nil},
		{name: "empty spec", spec: model.TypeSpec{}, expected: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, resolve(tt.spec), tt.expected)
		})
	}
}

func TestTypeResolveNilPackages(t *testing.T) {
	assert.Assert(t, typeResolve(nil)(model.TypeSpec{FQN: `"x".Y`}) == nil)
}

// TestTypeResolve_Described verifies the function is described and callable from a template.
func TestTypeResolve_Described(t *testing.T) {
	desc, build := FunctionsDescription()
	found := false
	for _, d := range desc.Descriptions() {
		if d.Name == "type_resolve" {
			found = d.Description != "" && d.Usage != ""
		}
	}
	assert.Assert(t, found, "type_resolve must be described with a description and usage")

	pkgs, foo, _, _, _ := resolveFixture(t) //nolint:dogsled // Why: only pkgs and foo are needed here.
	fm, dispose := build(&Context{
		ContextCloner: &render.RenderContext{Modules: render.NewModuleRegister()},
		Ignores:       NewIgnores(),
		Packages:      pkgs,
	}, nil, "")
	defer dispose()

	tpl := template.Must(template.New("t").Funcs(fm).Parse(
		`{{ range $f := .Fields }}{{ with $t := type_resolve $f.Type.Spec }}{{ $f.Name }}:{{ $t.Name }};{{ end }}{{ end }}`))
	fields := []*model.Var{
		{Name: "Ptr", Type: &model.TypeDefinition{Spec: specOf(types.NewPointer(foo))}},
		{Name: "Text", Type: &model.TypeDefinition{Spec: specOf(types.Typ[types.String])}},
	}
	var buf bytes.Buffer
	assert.NilError(t, tpl.Execute(&buf, map[string]any{"Fields": fields}))
	assert.Equal(t, buf.String(), "Ptr:Foo;")
}

// TestTypeResolveInspected resolves field types of an inspected package end to end.
func TestTypeResolveInspected(t *testing.T) {
	dir, err := filepath.Abs(filepath.Join("testdata", "typeresolve"))
	assert.NilError(t, err)
	assert.NilError(t, os.MkdirAll(dir, 0o755))
	t.Cleanup(func() { os.RemoveAll(filepath.Join("testdata", "typeresolve")) })
	src := `package typeresolve

type Address struct{ City string }

type Box[T any] struct{ Value T }

type User struct {
	Home   Address
	Work   *Address
	Boxed  Box[int]
	Many   []Address
	Name   string
}
`
	file := filepath.Join(dir, "model.go")
	assert.NilError(t, os.WriteFile(file, []byte(src), 0o600))
	pkgs, err := inspect.Inspect([]string{file}, dir)
	assert.NilError(t, err)

	user := pkgs.TypeByName("User")
	assert.Assert(t, user != nil && user.Struct != nil)

	resolve := typeResolve(pkgs)
	got := map[string]string{}
	for _, f := range user.Struct.Fields {
		if rt := resolve(f.Type.Spec); rt != nil {
			got[f.Name] = rt.Name
		}
	}
	assert.DeepEqual(t, got, map[string]string{"Home": "Address", "Work": "Address", "Boxed": "Box"})
}
