package acceptance_test

import (
	"testing"

	"github.com/getoutreach/plumber/internal/command/shape"
	"github.com/getoutreach/plumber/internal/command/template"
	"gotest.tools/v3/assert"
)

// TestFQNExists verifies fqn_exists sees the inspected packages of a shape run, with and
// without a mask deriving a different type name.
func TestFQNExists(t *testing.T) {
	cfg := &shape.Config{}
	cfg.Templates.Content = []template.ContentConfig{{Name: "fqn.exists", Content: `{{define "plumber/command/shape/struct"}}
const (
	ModelExists = {{ fqn_exists $.Type.Spec.FQN }}
	FilterExists = {{ fqn_exists $.Type.Spec.FQN "%s_Filter" }}
	SortExists = {{ fqn_exists $.Type.Spec.FQN "%s_Sort" }}
	LocalExists = {{ fqn_exists "\"./\".Missing" }}
)
{{end}}`}}
	err := withFixture(
		cfg,
		func(ctx FixtureContext) error {
			assert.NilError(t, shape.Run(ctx.ShapingContext, ctx.Cfg, nil))
			ctx.AssertContent(t, "fqnexists/generated.go", "fqnexists/generated.go.golden")
			return nil
		},
		"fqnexists/model.go",
	)
	assert.NilError(t, err)
}
