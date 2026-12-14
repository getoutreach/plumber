package acceptance_test

import (
	"os"
	"strings"
	"testing"

	"github.com/getoutreach/plumber/internal/command/shape"
	"github.com/getoutreach/plumber/internal/command/shape/config"
	"github.com/getoutreach/plumber/internal/command/shape/defaults"
	"github.com/getoutreach/plumber/internal/command/template"
	"gotest.tools/v3/assert"
)

const rowDescribeTemplate = `{{define "plumber/command/shape/struct"}}
// Describe describes {{ $.Type.Name }}.
func (w *{{ $.Type.Name }}) Describe() string {
	return "{{ $.Type.Name }}{{ with $.Scope.Custom.AdapterRow }} row={{ .Name }}{{ end }}"
}
{{end}}`

// scopeOptionalConfig returns a config with the default option schemas (so the
// optional named arg is validated) and a macro using an optional plumber:scope.
func scopeOptionalConfig(t *testing.T) *shape.Config {
	t.Helper()
	def, err := defaults.Load()
	assert.NilError(t, err)
	cfg := &shape.Config{Options: def.Options}
	cfg.Templates.Content = []template.ContentConfig{{Name: "rowdescribe", Content: rowDescribeTemplate}}
	cfg.Macros = []config.MacroConfig{{PlumberMacro: &config.PlumberMacroConfig{
		AnnotationSchemaConfig: config.AnnotationSchemaConfig{Name: "@rowdescribe"},
		Annotations: []config.AnnotationConfig{
			{Name: "plumber:shape"},
			{Name: "plumber:template", Args: []string{"rowdescribe"}},
			{Name: "plumber:mode", Args: []string{"inplace"}},
			{Name: "plumber:output", Args: []string{"describe.go"}},
			{
				Name:      "plumber:scope",
				Args:      []string{"AdapterRow"},
				NamedArgs: map[string]string{"type": `{{ dig "adapter_row" "" .Source.NamedArgs }}`, "optional": "true"},
			},
		},
	}}}
	return cfg
}

// TestScopeOptional verifies that an optional plumber:scope with an empty type does not
// fail and yields nil, while a provided type is resolved.
func TestScopeOptional(t *testing.T) {
	for source, want := range map[string]string{
		"without.go.txt": `return "Worker"`,
		"with.go.txt":    `return "Worker row=WorkerRow"`,
	} {
		t.Run(source, func(t *testing.T) {
			err := withFixture(
				scopeOptionalConfig(t),
				func(ctx FixtureContext) error {
					assert.NilError(t, os.Rename("scopeoptional/"+source, "scopeoptional/comments.go"))
					assert.NilError(t, shape.Run(ctx.ShapingContext, ctx.Cfg, nil))
					data, err := os.ReadFile("scopeoptional/describe.go")
					assert.NilError(t, err)
					assert.Assert(t, strings.Contains(string(data), want), string(data))
					return nil
				},
				"scopeoptional/types.go",
				"scopeoptional/"+source,
			)
			assert.NilError(t, err)
		})
	}
}
