// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: Tests that describe resolves macro handlers through nested macro invocations.

package describe

import (
	"testing"

	"gotest.tools/v3/assert"

	"github.com/getoutreach/plumber/internal/command/shape"
	"github.com/getoutreach/plumber/internal/command/shape/config"
	"github.com/getoutreach/plumber/internal/command/shape/defaults"
	"github.com/getoutreach/plumber/internal/command/shape/structure"
)

func macro(name, content, handler string) config.MacroConfig {
	return config.MacroConfig{PlumberMacro: &config.PlumberMacroConfig{
		AnnotationSchemaConfig: config.AnnotationSchemaConfig{Name: name, Handler: handler},
		Content:                content,
	}}
}

func TestBuildMacroHandlerNested(t *testing.T) {
	cfg := &shape.Config{
		Options: []config.AnnotationSchemaConfig{{Name: "plumber:shape", Handler: "shape.file"}},
		Macros: []config.MacroConfig{
			// Bundle declared before the macros it invokes.
			macro("@bundle", "// plumber:context [[ .Params.Entity.Model.Spec.FQN ]]\n// @leaf\n// @mid", ""),
			macro("@mid", "// @leaf", ""),
			macro("@leaf", "// plumber:shape", ""),
			macro("@explicit", "// @leaf", "custom"),
			macro("@cycle.a", "// @cycle.b", ""),
			macro("@cycle.b", "// @cycle.a", ""),
		},
	}
	desc := Build(cfg, &structure.NoopResolver{})
	got := map[string]string{}
	for _, m := range desc.Macros {
		got[m.Name] = m.Metadata.Handler
	}
	assert.DeepEqual(t, got, map[string]string{
		"@bundle":   "shape.file",
		"@mid":      "shape.file",
		"@leaf":     "shape.file",
		"@explicit": "custom",
		"@cycle.a":  "",
		"@cycle.b":  "",
	})
}

// TestBuildMacroHandlerDefaultEntryPoints verifies that every built-in entry-point
// annotation carries a handler, so a macro whose body only has plumber:render (no shape
// or derive) still resolves one.
func TestBuildMacroHandlerDefaultEntryPoints(t *testing.T) {
	defaultCfg, err := defaults.Load()
	assert.NilError(t, err)

	cfg := &shape.Config{
		Options: defaultCfg.Options,
		Macros: []config.MacroConfig{
			macro("@only.render", "// plumber:context ./\n// plumber:render\n// plumber:template x", ""),
			macro("@only.shape", "// plumber:shape", ""),
			macro("@only.derive", "// plumber:derive", ""),
		},
	}
	got := map[string]string{}
	for _, m := range Build(cfg, &structure.NoopResolver{}).Macros {
		got[m.Name] = m.Metadata.Handler
	}
	assert.DeepEqual(t, got, map[string]string{
		"@only.render": "plumber[shape.file]",
		"@only.shape":  "plumber[shape.file]",
		"@only.derive": "plumber[shape.file]",
	})
}
