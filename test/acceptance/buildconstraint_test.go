package acceptance_test

import (
	"testing"

	"github.com/getoutreach/plumber/internal/command/shape"
	"github.com/getoutreach/plumber/internal/command/template"
	"gotest.tools/v3/assert"
)

// TestBuildConstraint verifies that file_build_constraint is honoured by generated
// outputs (combined with AND when several are set) and by inplace merges, which create
// or extend a file from declarations only. A constraint must not leak between
// transformations and an existing constraint of a file is never changed.
func TestBuildConstraint(t *testing.T) {
	cfg := &shape.Config{}
	cfg.Templates.Content = []template.ContentConfig{
		{Name: "bc.linux", Content: `{{define "plumber/command/shape/struct"}}{{ file_build_constraint "linux" }}
// {{ $.Type.Name }}Gen is generated.
type {{ $.Type.Name }}Gen struct{}
{{end}}`},
		{Name: "bc.norace", Content: `{{define "plumber/command/shape/struct"}}{{ file_build_constraint "!race" }}
// {{ $.Type.Name }}Gen is generated.
type {{ $.Type.Name }}Gen struct{}
{{end}}`},
		{Name: "bc.plain", Content: `{{define "plumber/command/shape/struct"}}
// {{ $.Type.Name }}Gen is generated.
type {{ $.Type.Name }}Gen struct{}
{{end}}`},
	}
	err := withFixture(
		cfg,
		func(ctx FixtureContext) error {
			assert.NilError(t, shape.Run(ctx.ShapingContext, ctx.Cfg, nil))
			for _, f := range []string{"gen.go", "multi.go", "inplace.go", "nobuild.go", "existing.go"} {
				ctx.AssertContent(t, "buildconstraint/"+f, "buildconstraint/"+f+".golden")
			}
			return nil
		},
		"buildconstraint/model.go",
		"buildconstraint/existing.go",
	)
	assert.NilError(t, err)
}
