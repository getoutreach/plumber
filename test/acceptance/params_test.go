package acceptance_test

import (
	"testing"

	"github.com/getoutreach/plumber/internal/command/shape"
	"github.com/getoutreach/plumber/internal/command/shape/config"
	"github.com/getoutreach/plumber/internal/command/template"
	"gotest.tools/v3/assert"
)

// describePairTemplate renders a Describe method using a group param.
const describePairTemplate = `{{define "plumber/command/shape/struct"}}
// Describe returns the {{ $.Type.Name }} name (paired with {{ $.Scope.Params.Pair.Secondary.Name }}).
func (w *{{ $.Type.Name }}) Describe() string {
	return w.Name
}
{{end}}`

// describePairContent is a macro body with two context segments. The first one uses
// early [[ ]] templates, the second one lazy {{ }} templates (quoted, as annotation
// arguments are split on whitespace).
const describePairContent = `
// plumber:context [[ .Params.Pair.Primary.Spec.FQN ]]
// plumber:shape
// plumber:template describe
// plumber:mode inplace
// plumber:output [[ snakecase .Params.Pair.Primary.Name ]]_describe.go
//
// plumber:context ` + "`{{ .Params.Pair.Secondary.Spec.FQN }}`" + `
// plumber:shape
// plumber:template describe
// plumber:mode inplace
// plumber:output ` + "`{{ snakecase .Type.Name }}_describe.go`" + `
`

// paramsConfig returns a shape config with the @describe_pair macro.
func paramsConfig(required ...string) *shape.Config {
	cfg := &shape.Config{}
	cfg.Templates.Content = []template.ContentConfig{{Name: "describe", Content: describePairTemplate}}
	params := []config.MacroParamConfig{
		{Name: "Pair.Primary", Required: true},
		{Name: "Pair.Secondary", Required: true},
	}
	for _, r := range required {
		params = append(params, config.MacroParamConfig{Name: r, Required: true})
	}
	cfg.Macros = []config.MacroConfig{{PlumberMacro: &config.PlumberMacroConfig{
		AnnotationSchemaConfig: config.AnnotationSchemaConfig{Name: "@describe_pair"},
		Params:                 params,
		Content:                describePairContent,
	}}}
	return cfg
}

// TestMacroParams verifies typed plumber:param values in macro content ([[ ]]), lazy
// annotation values ({{ .Params }}) and render templates ($.Scope.Params), with one
// macro producing several plumber:context segments.
func TestMacroParams(t *testing.T) {
	err := withFixture(
		paramsConfig(),
		func(ctx FixtureContext) error {
			assert.NilError(t, shape.Run(ctx.ShapingContext, ctx.Cfg, nil))
			ctx.AssertContent(t, "params/worker_describe.go", "params/worker_describe.go.golden")
			ctx.AssertContent(t, "params/job_describe.go", "params/job_describe.go.golden")
			return nil
		},
		"params/types.go",
		"params/bundle.go",
	)
	assert.NilError(t, err)
}

// TestMacroParamsMissingRequired verifies that missing required params are reported.
func TestMacroParamsMissingRequired(t *testing.T) {
	err := withFixture(
		paramsConfig("Pair.Third"),
		func(ctx FixtureContext) error {
			err := shape.Run(ctx.ShapingContext, ctx.Cfg, nil)
			assert.ErrorContains(t, err, `missing required plumber:param: Pair.Third`)
			return nil
		},
		"params/types.go",
		"params/bundle.go",
	)
	assert.NilError(t, err)
}
