package acceptance_test

import (
	"os"
	"testing"

	"github.com/getoutreach/plumber/internal/command/shape"
	"github.com/getoutreach/plumber/internal/command/shape/config"
	"gotest.tools/v3/assert"
)

// cascadeParamConfig extends the cascade templates with a macro taking a typed param.
func cascadeParamConfig(maxPasses int) *shape.Config {
	cfg := cascadeConfig(maxPasses)
	cfg.Macros = []config.MacroConfig{{PlumberMacro: &config.PlumberMacroConfig{
		AnnotationSchemaConfig: config.AnnotationSchemaConfig{Name: "@cascade.describe"},
		Params:                 []config.MacroParamConfig{{Name: "Target", Required: true}},
		Content: `
// plumber:context [[ .Params.Target.Spec.FQN ]]
// plumber:shape
// plumber:template cascade.d
// plumber:output d_gen.go
`,
	}}}
	return cfg
}

// TestCascadeParamImplicitDependency verifies that a typed plumber:param is an implicit
// dependency: the macro group is skipped while the type does not exist and processed in a
// later pass once another transformation generated it.
func TestCascadeParamImplicitDependency(t *testing.T) {
	err := withFixture(
		cascadeParamConfig(0),
		func(ctx FixtureContext) error {
			assert.NilError(t, shape.Run(ctx.ShapingContext, ctx.Cfg, nil))
			ctx.AssertContent(t, "cascadeparam/d_gen.go", "cascadeparam/d_gen.go.golden")
			return nil
		},
		"cascadeparam/model.go",
	)
	assert.NilError(t, err)
}

// TestCascadeParamSkippedWithoutType verifies that, without cascading, the group with an
// unresolved param type is skipped without failing the run.
func TestCascadeParamSkippedWithoutType(t *testing.T) {
	err := withFixture(
		cascadeParamConfig(1),
		func(ctx FixtureContext) error {
			assert.NilError(t, shape.Run(ctx.ShapingContext, ctx.Cfg, nil))
			_, statErr := os.Stat("cascadeparam/d_gen.go")
			assert.Assert(t, os.IsNotExist(statErr), "macro must not run before its param type exists")
			return nil
		},
		"cascadeparam/model.go",
	)
	assert.NilError(t, err)
}
