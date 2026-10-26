package acceptance_test

import (
	"os"
	"testing"

	"github.com/getoutreach/plumber/internal/command/shape"
	"github.com/getoutreach/plumber/internal/command/template"
	"gotest.tools/v3/assert"
)

// describeTypeTemplate renders a Describe method on the context type.
const describeTypeTemplate = `{{define "plumber/command/shape/struct"}}
// Describe returns the {{ $.Type.Name }} name.
func (w *{{ $.Type.Name }}) Describe() string {
	return w.Name
}
{{end}}`

// multiContextConfig returns a shape config with the describe template registered.
func multiContextConfig() *shape.Config {
	cfg := &shape.Config{}
	cfg.Templates.Content = []template.ContentConfig{{Name: "describe", Content: describeTypeTemplate}}
	return cfg
}

// TestMultipleContextsInGroup verifies that every plumber:context in a comment group
// starts a new segment whose transformations target that context type.
func TestMultipleContextsInGroup(t *testing.T) {
	err := withFixture(
		multiContextConfig(),
		func(ctx FixtureContext) error {
			assert.NilError(t, shape.Run(ctx.ShapingContext, ctx.Cfg, nil))
			ctx.AssertContent(t, "multicontext/worker_describe.go", "multicontext/worker_describe.go.golden")
			ctx.AssertContent(t, "multicontext/job_describe.go", "multicontext/job_describe.go.golden")
			return nil
		},
		"multicontext/types.go",
		"multicontext/contexts.go",
	)
	assert.NilError(t, err)
}

// TestContextOnDeclarationFails verifies that plumber:context is rejected on declarations.
func TestContextOnDeclarationFails(t *testing.T) {
	err := withFixture(
		multiContextConfig(),
		func(ctx FixtureContext) error {
			assert.NilError(t, os.Rename("multicontext/declaration.go.txt", "multicontext/declaration.go"))
			err := shape.Run(ctx.ShapingContext, ctx.Cfg, nil)
			assert.ErrorContains(t, err, "only allowed in free-floating comment groups")
			return nil
		},
		"multicontext/types.go",
		"multicontext/declaration.go.txt",
	)
	assert.NilError(t, err)
}
