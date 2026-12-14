// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: Tests that describe exposes macro params and slots in all formats.

package describe

import (
	"encoding/json"
	"strings"
	"testing"

	"gotest.tools/v3/assert"

	"github.com/getoutreach/plumber/internal/command/shape"
	"github.com/getoutreach/plumber/internal/command/shape/config"
	"github.com/getoutreach/plumber/internal/command/shape/structure"
)

// bundleMacroConfig returns a config with a macro declaring params, slots and early content.
func bundleMacroConfig() *shape.Config {
	return &shape.Config{
		Options: []config.AnnotationSchemaConfig{{Name: "plumber:shape", Handler: "fmt"}},
		Macros: []config.MacroConfig{
			{PlumberMacro: &config.PlumberMacroConfig{
				AnnotationSchemaConfig: config.AnnotationSchemaConfig{Name: "@bundle"},
				Params: []config.MacroParamConfig{
					{Name: "Table.Model", Required: true, Description: "Table model"},
					{Name: "Entity.Filter"},
				},
				Slots: []config.MacroSlotConfig{{Name: "schema", Description: "Extra schema annotations"}},
				Content: `// plumber:context [[ .Params.Table.Model.Spec.FQN ]]
// plumber:shape
// plumber:output [[ snakecase .Params.Table.Model.Name ]].go
[[- if .Params.Entity ]]
// plumber:context [[ .Params.Entity.Filter.Spec.FQN ]]
// plumber:shape
[[- end ]]
// plumber:slot_annotations schema`,
			}},
			{PlumberMacro: &config.PlumberMacroConfig{
				AnnotationSchemaConfig: config.AnnotationSchemaConfig{Name: "@plain"},
			}},
		},
	}
}

func TestBuildMacroParamsAndSlots(t *testing.T) {
	desc := Build(bundleMacroConfig(), &structure.NoopResolver{})
	assert.Equal(t, len(desc.Macros), 2)

	m := desc.Macros[0]
	assert.DeepEqual(t, m.Params, []MacroParamDescription{
		{Name: "Table.Model", Required: true, Description: "Table model"},
		{Name: "Entity.Filter"},
	})
	assert.DeepEqual(t, m.Slots, []MacroSlotDescription{{Name: "schema", Description: "Extra schema annotations"}})
	// Handler lookup still works for annotations of early-templated content.
	assert.Equal(t, m.Metadata.Handler, "fmt")

	assert.Assert(t, desc.Macros[1].Params == nil)
	assert.Assert(t, desc.Macros[1].Slots == nil)
}

func TestMDFormatMacroParamsAndSlots(t *testing.T) {
	f, err := Format("md")
	assert.NilError(t, err)
	out, err := f.Format(Build(bundleMacroConfig(), &structure.NoopResolver{}))
	assert.NilError(t, err)
	s := string(out)

	bundle := s[strings.Index(s, "### @bundle"):strings.Index(s, "### @plain")]
	for _, want := range []string{
		"**Params** (`plumber:param \"<Name>\" type=<FQN>`):",
		"- `Table.Model` (required) — Table model",
		"- `Entity.Filter`\n",
		"**Slots** (`plumber:slot <name>`):",
		"- `schema` — Extra schema annotations",
	} {
		assert.Assert(t, strings.Contains(bundle, want), "missing %q in:\n%s", want, bundle)
	}

	_, plain, found := strings.Cut(s, "### @plain")
	assert.Assert(t, found, "missing @plain section")
	assert.Assert(t, !strings.Contains(plain, "**Params**"))
	assert.Assert(t, !strings.Contains(plain, "**Slots**"))
}

func TestStructuredFormatsMacroParamsAndSlots(t *testing.T) {
	desc := Build(bundleMacroConfig(), &structure.NoopResolver{})

	f, err := Format("json")
	assert.NilError(t, err)
	out, err := f.Format(desc)
	assert.NilError(t, err)
	var parsed struct {
		Macros []struct {
			Name   string           `json:"name"`
			Params []map[string]any `json:"params"`
			Slots  []map[string]any `json:"slots"`
		} `json:"macros"`
	}
	assert.NilError(t, json.Unmarshal(out, &parsed))
	assert.Equal(t, parsed.Macros[0].Params[0]["name"], "Table.Model")
	assert.Equal(t, parsed.Macros[0].Params[0]["required"], true)
	assert.Equal(t, parsed.Macros[0].Slots[0]["name"], "schema")
	_, afterPlain, found := strings.Cut(string(out), `"@plain"`)
	assert.Assert(t, found, "missing @plain entry")
	assert.Assert(t, !strings.Contains(afterPlain, `"params"`))

	f, err = Format("yaml")
	assert.NilError(t, err)
	out, err = f.Format(desc)
	assert.NilError(t, err)
	for _, want := range []string{"params:", "name: Table.Model", "required: true", "slots:", "name: schema"} {
		assert.Assert(t, strings.Contains(string(out), want), "missing %q in yaml", want)
	}
}
