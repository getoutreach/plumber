package acceptance_test

import (
	"os"
	"strings"
	"testing"

	"github.com/getoutreach/plumber/internal/command/shape"
	"github.com/getoutreach/plumber/internal/command/shape/config"
	"github.com/getoutreach/plumber/internal/command/template"
	"gotest.tools/v3/assert"
)

const bundleQueryTemplate = `{{define "plumber/command/shape/struct"}}
// Query{{ $.Type.Name }} queries {{ $.Scope.Custom.Adapter.Name }}.
const Query{{ $.Type.Name }} = "{{ $.Type.Name }}"
{{end}}`

const bundleSchemaTemplate = `{{define "plumber/command/shape/struct"}}
// Schema{{ $.Type.Name }} describes the table.
const Schema{{ $.Type.Name }} = "{{ $.Type.Name }}
{{- if not (ignored "columns") }}:{{ range $i, $f := $.Type.Struct.Fields }}{{ if $i }},{{ end }}{{ $f.Name }}{{ end }}{{ end }}
{{- with $.Scope.Custom.Domain }} domain={{ .Name }}{{ end }}"
{{end}}`

// bundleConfig returns the stand-in jet macros: two inner macros (@jet.query, @jet.schema
// with a "schema" slot) and the @jet.bundle macro combining them with typed params.
func bundleConfig() *shape.Config {
	cfg := &shape.Config{}
	cfg.Templates.Content = []template.ContentConfig{
		{Name: "query", Content: bundleQueryTemplate},
		{Name: "schema", Content: bundleSchemaTemplate},
	}
	macro := func(name, content string, mod func(*config.PlumberMacroConfig)) config.MacroConfig {
		m := &config.PlumberMacroConfig{AnnotationSchemaConfig: config.AnnotationSchemaConfig{Name: name}, Content: content}
		if mod != nil {
			mod(m)
		}
		return config.MacroConfig{PlumberMacro: m}
	}
	cfg.Macros = []config.MacroConfig{
		macro("@jet.query", `
// plumber:shape
// plumber:template query
// plumber:output query_[[ .Source.NamedArgs.table | snakecase ]].go
`, nil),
		macro("@jet.schema", `
// plumber:shape
// plumber:template schema
// plumber:output schema_[[ .Source.NamedArgs.table | snakecase ]].go
// plumber:slot_annotations schema
`, func(m *config.PlumberMacroConfig) {
			m.Slots = []config.MacroSlotConfig{{Name: "schema"}}
		}),
		macro("@jet.bundle", `
// plumber:context [[ .Params.Entity.Filter.Spec.FQN ]]
// @jet.query table=[[ .Params.Table.Model.Name ]]
// plumber:scope "Adapter" type=[[ .Params.Table.Model.Spec.FQN ]]
//
// plumber:context [[ .Params.Table.Model.Spec.FQN ]]
// @jet.schema table=[[ .Params.Table.Model.Name ]]
// plumber:scope "Domain" type=[[ .Params.Entity.Model.Spec.FQN ]]
// plumber:slot schema
// plumber:slot_annotations schema
//
// plumber:context [[ .Params.Table.Revision.Spec.FQN ]]
// @jet.schema table=[[ .Params.Table.Revision.Name ]]
`, func(m *config.PlumberMacroConfig) {
			m.Slots = []config.MacroSlotConfig{{Name: "schema", Description: "Extra annotations of the table schema."}}
			for _, p := range []string{"Table.Model", "Table.Revision", "Entity.Model", "Entity.Filter"} {
				m.Params = append(m.Params, config.MacroParamConfig{Name: p, Required: true})
			}
		}),
	}
	return cfg
}

// runBundleFixture generates the bundle fixture using the given comment file
// (manual.go.txt or bundle.go.txt) and returns the generated files.
func runBundleFixture(t *testing.T, source string) map[string]string {
	t.Helper()
	files := map[string]string{}
	err := withFixture(
		bundleConfig(),
		func(ctx FixtureContext) error {
			assert.NilError(t, os.Rename("bundle/model/"+source, "bundle/model/comments.go"))
			assert.NilError(t, shape.Run(ctx.ShapingContext, ctx.Cfg, nil))
			for _, f := range []string{"query_article.go", "schema_article.go", "schema_article_versioned.go"} {
				ctx.AssertContent(t, "bundle/model/"+f, "bundle/"+f+".golden")
				data, err := os.ReadFile("bundle/model/" + f)
				assert.NilError(t, err)
				files[f] = string(data)
			}
			return nil
		},
		"bundle/entity/entity.go",
		"bundle/model/model.go",
		"bundle/model/"+source,
	)
	assert.NilError(t, err)
	return files
}

// TestBundleEquivalence verifies that a single macro invocation with typed params,
// nested macros, several plumber:context segments and a slot generates exactly the
// same files as the equivalent hand-written comment group.
func TestBundleEquivalence(t *testing.T) {
	manual := runBundleFixture(t, "manual.go.txt")
	bundle := runBundleFixture(t, "bundle.go.txt")
	assert.DeepEqual(t, bundle, manual)
	assert.Assert(t, strings.Contains(manual["schema_article.go"], `"Article domain=Article"`))
}
