package acceptance_test

import (
	"os"
	"testing"

	"github.com/getoutreach/plumber/internal/command/shape"
	"github.com/getoutreach/plumber/internal/command/template"
	"gotest.tools/v3/assert"
)

// typeNamesTemplate renders a function listing the types of the package context; it has no
// context type.
const typeNamesTemplate = `{{define "plumber/command/render"}}
// TypeNames returns the names of the types of {{ $.Scope.Context.Package.Name }}.
func TypeNames() []string {
	return []string{ {{- range $.Scope.Context.Package.Types }}"{{ .Name }}",{{ end -}} }
}
{{end}}`

// typeKindTemplate renders the kind of the context type with plumber:render.
const typeKindTemplate = `{{define "plumber/command/render"}}
// {{ annotation_value $.Scope.Subject "plumber:name" }} is the name given to plumber:render.
// {{ $.Type.Name }}Kind returns the kind of {{ $.Type.Name }}.
func {{ $.Type.Name }}Kind() string {
	return "{{ $.Type.Spec.Kind }}"
}
{{end}}`

// renderContextConfig returns a shape config with the plumber:render templates registered.
func renderContextConfig() *shape.Config {
	cfg := &shape.Config{}
	cfg.Templates.Content = []template.ContentConfig{
		{Name: "typenames", Content: typeNamesTemplate},
		{Name: "typekind", Content: typeKindTemplate},
	}
	return cfg
}

// TestRenderPackageContext verifies that plumber:render works without a type, for a
// package-only plumber:context, and with any kind of context type.
func TestRenderPackageContext(t *testing.T) {
	err := withFixture(
		renderContextConfig(),
		func(ctx FixtureContext) error {
			assert.NilError(t, shape.Run(ctx.ShapingContext, ctx.Cfg, nil))
			ctx.AssertContent(t, "rendercontext/typenames.go", "rendercontext/typenames.go.golden")
			ctx.AssertContent(t, "rendercontext/worker_kind.go", "rendercontext/worker_kind.go.golden")
			return nil
		},
		"rendercontext/types.go",
		"rendercontext/contexts.go",
	)
	assert.NilError(t, err)
}

// TestRenderPackageContextRelativeTo verifies that relative_to=context of a package-only
// plumber:context resolves a relative plumber:output to the directory of the context
// package, not to the annotated package.
func TestRenderPackageContextRelativeTo(t *testing.T) {
	err := withFixture(
		renderContextConfig(),
		func(ctx FixtureContext) error {
			assert.NilError(t, shape.Run(ctx.ShapingContext, ctx.Cfg, nil))
			ctx.AssertContent(t, "rendercontextrel/entity/typenames.go", "rendercontextrel/typenames.go.golden")
			_, err := os.Stat("rendercontextrel/model/typenames.go")
			assert.Assert(t, os.IsNotExist(err), "output must not be written to the annotated package")
			return nil
		},
		"rendercontextrel/entity/types.go",
		"rendercontextrel/model/contexts.go",
	)
	assert.NilError(t, err)
}
