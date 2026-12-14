// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: Tests for macro params and early macro content rendering.

package expand

import (
	"errors"
	"strings"
	"testing"

	"github.com/getoutreach/plumber/internal/command/shape/config"
	"github.com/getoutreach/plumber/internal/command/shape/contract"
	"github.com/getoutreach/plumber/query/model"
	"gotest.tools/v3/assert"
)

func TestSetNested(t *testing.T) {
	m := map[string]any{}
	assert.NilError(t, setNested(m, "Table.Model", 1))
	assert.NilError(t, setNested(m, "Table.Revision", 2))
	assert.NilError(t, setNested(m, "Entity", 3))
	assert.DeepEqual(t, m, map[string]any{
		"Table":  map[string]any{"Model": 1, "Revision": 2},
		"Entity": 3,
	})

	assert.ErrorContains(t, setNested(m, "Table.Model", 4), "duplicate param")
	assert.ErrorContains(t, setNested(m, "Table", 4), "collides with params nested under it")
	assert.ErrorContains(t, setNested(m, "Entity.Model", 4), `collides with param "Entity"`)
	assert.ErrorContains(t, setNested(m, "A..B", 4), "invalid param name")
}

func TestValidateMacroParams(t *testing.T) {
	macro := &config.PlumberMacroConfig{
		AnnotationSchemaConfig: config.AnnotationSchemaConfig{Name: "@m"},
		Params: []config.MacroParamConfig{
			{Name: "A", Required: true},
			{Name: "B"},
		},
	}
	assert.NilError(t, validateMacroParams(macro, []string{"A"}))
	assert.ErrorContains(t, validateMacroParams(macro, []string{"B"}), "missing required plumber:param: A")
}

func TestValidateUnknownParams(t *testing.T) {
	declares := &config.PlumberMacroConfig{Params: []config.MacroParamConfig{{Name: "A"}}}
	plain := &config.PlumberMacroConfig{}

	assert.NilError(t, validateUnknownParams([]*config.PlumberMacroConfig{declares}, []string{"A"}))
	assert.ErrorContains(t,
		validateUnknownParams([]*config.PlumberMacroConfig{declares, plain}, []string{"A", "X"}),
		"unknown plumber:param: X (declared: A)")
	// No invoked macro declares params: nothing to check against.
	assert.NilError(t, validateUnknownParams([]*config.PlumberMacroConfig{plain}, []string{"X"}))
}

func TestRenderMacroContent(t *testing.T) {
	data := earlyTemplateData{
		Params: map[string]any{"Table": map[string]any{"Model": &model.Type{Name: "Article"}}},
		Source: &sourceAnnotationData{NamedArgs: model.NamedArgsTemplateData(map[string]string{"x": "1"})},
	}
	out, err := renderMacroContent("@m", `// a [[ .Params.Table.Model.Name ]] [[ dig "y" "def" .Source.NamedArgs ]]
[[- if .Params.Table ]]
// b {{ .Type.Name }}
[[- end ]]`, data)
	assert.NilError(t, err)
	assert.Equal(t, out, "// a Article def\n// b {{ .Type.Name }}")

	plain := "// plumber:output {{ .Type.Name }}.go"
	out, err = renderMacroContent("@m", plain, data)
	assert.NilError(t, err)
	assert.Equal(t, out, plain)

	_, err = renderMacroContent("@m", "[[ .Params.Missing.Name ]]", data)
	assert.ErrorContains(t, err, `rendering content of macro "@m"`)
}

// macroMapOf builds a macro map from (name, content) pairs.
func macroMapOf(macros ...*config.PlumberMacroConfig) map[string]*config.PlumberMacroConfig {
	m := map[string]*config.PlumberMacroConfig{}
	for _, mc := range macros {
		m[mc.Name] = mc
	}
	return m
}

// contentMacro creates a macro with the given content.
func contentMacro(name, content string, params ...config.MacroParamConfig) *config.PlumberMacroConfig {
	return &config.PlumberMacroConfig{
		AnnotationSchemaConfig: config.AnnotationSchemaConfig{Name: name},
		Content:                content,
		Params:                 params,
	}
}

func TestNestedMacros(t *testing.T) {
	macros := macroMapOf(
		contentMacro("@outer", "// @inner name=[[ index .Source.Args 0 ]]View"),
		&config.PlumberMacroConfig{
			AnnotationSchemaConfig: config.AnnotationSchemaConfig{Name: "@inner"},
			Annotations: []config.AnnotationConfig{
				{Name: "plumber:derive", Args: []string{"{{ .Source.NamedArgs.name }}"}},
			},
		},
	)
	out, invoked, err := expandAnnotations(nil, nil,
		model.Annotations{model.NewAnnotation("@outer", []string{"User"})}, macros, nil, nil, nil)
	assert.NilError(t, err)
	assert.Equal(t, len(invoked), 2)

	names := make([]string, 0, len(out))
	for _, a := range out {
		names = append(names, a.Name)
	}
	assert.DeepEqual(t, names, []string{"@outer", "@inner", "plumber:derive"})

	derive := out[2]
	assert.Assert(t, derive.ImpliedBy != nil)
	assert.Equal(t, derive.ImpliedBy.Name, "@inner")
	assert.Equal(t, derive.ImpliedBy.NamedArgs["name"], "UserView")
	assert.Equal(t, derive.ImpliedBy.ImpliedBy.Name, "@outer")
}

func TestNestedMacrosCycle(t *testing.T) {
	macros := macroMapOf(contentMacro("@a", "// @b"), contentMacro("@b", "// @a"))
	_, _, err := expandAnnotations(nil, nil, model.Annotations{model.NewAnnotation("@a", nil)}, macros, nil, nil, nil)
	assert.ErrorContains(t, err, "macro cycle: @a -> @b -> @a")
}

func TestNestedMacrosValidateInnerParams(t *testing.T) {
	macros := macroMapOf(
		contentMacro("@outer", "// @inner"),
		contentMacro("@inner", "", config.MacroParamConfig{Name: "Entity", Required: true}),
	)
	_, _, err := expandAnnotations(nil, nil, model.Annotations{model.NewAnnotation("@outer", nil)}, macros, nil, nil, nil)
	assert.ErrorContains(t, err, `macro "@inner": missing required plumber:param: Entity`)
}

// slotMacro creates a macro with content and declared slots.
func slotMacro(name, content string, slots ...string) *config.PlumberMacroConfig {
	m := contentMacro(name, content)
	for _, s := range slots {
		m.Slots = append(m.Slots, config.MacroSlotConfig{Name: s})
	}
	return m
}

// annotationNames returns "name args" strings of annotations.
func annotationNames(anns model.Annotations) []string {
	out := make([]string, 0, len(anns))
	for _, a := range anns {
		out = append(out, strings.TrimSpace(a.Name+" "+strings.Join(a.Args, " ")))
	}
	return out
}

func TestSlots(t *testing.T) {
	macros := macroMapOf(
		slotMacro("@bundle", `// plumber:context A
// plumber:shape
// plumber:slot_annotations schema
// plumber:context B
// @inner
// plumber:slot columns
// plumber:slot_annotations columns`, "schema", "columns"),
		slotMacro("@inner", `// plumber:derive Inner
// plumber:slot_annotations columns`, "columns"),
	)
	input := model.Annotations{
		model.NewAnnotation("@bundle", nil),
		model.NewAnnotation("plumber:slot", []string{"schema"}),
		model.NewAnnotation("plumber:ignore", []string{"filter"}),
		model.NewAnnotation("plumber:slot", []string{"columns"}),
		model.NewAnnotation("plumber:comment", []string{"col"}),
	}
	out, _, err := expandAnnotations(nil, nil, input, macros, nil, nil, nil)
	assert.NilError(t, err)
	assert.DeepEqual(t, annotationNames(out), []string{
		"@bundle",
		"plumber:context A",
		"plumber:shape",
		"plumber:ignore filter",
		"plumber:context B",
		"@inner",
		"plumber:derive Inner",
		"plumber:comment col",
	})
	// Slotted annotations stay the caller's (no ImpliedBy).
	assert.Assert(t, out[3].ImpliedBy == nil)
}

func TestSlotSectionEndsAtContext(t *testing.T) {
	macros := macroMapOf(slotMacro("@m", "// plumber:shape\n// plumber:slot_annotations a", "a"))
	out, _, err := expandAnnotations(nil, nil, model.Annotations{
		model.NewAnnotation("@m", nil),
		model.NewAnnotation("plumber:slot", []string{"a"}),
		model.NewAnnotation("plumber:ignore", []string{"x"}),
		model.NewAnnotation("plumber:context", []string{"B"}),
		model.NewAnnotation("plumber:derive", []string{"D"}),
	}, macros, nil, nil, nil)
	assert.NilError(t, err)
	assert.DeepEqual(t, annotationNames(out), []string{
		"@m", "plumber:shape", "plumber:ignore x", "plumber:context B", "plumber:derive D",
	})
}

func TestSlotsErrors(t *testing.T) {
	macros := macroMapOf(
		slotMacro("@m", "// plumber:slot_annotations a", "a"),
		slotMacro("@bad", "// plumber:slot_annotations zzz", "a"),
	)
	tests := []struct {
		name  string
		input model.Annotations
		err   string
	}{
		{
			name:  "unknown slot",
			input: model.Annotations{model.NewAnnotation("@m", nil), model.NewAnnotation("plumber:slot", []string{"x"})},
			err:   `macro "@m" has no slot "x" (declared: a)`,
		},
		{
			name:  "slot without macro",
			input: model.Annotations{model.NewAnnotation("plumber:slot", []string{"a"})},
			err:   "has no macro invocation above it",
		},
		{
			name: "param in slot",
			input: model.Annotations{
				model.NewAnnotation("@m", nil),
				model.NewAnnotation("plumber:slot", []string{"a"}),
				model.NewAnnotation("plumber:param", []string{"X"}),
			},
			err: "plumber:param is not allowed in plumber:slot a",
		},
		{
			name:  "undeclared slot in body",
			input: model.Annotations{model.NewAnnotation("@bad", nil)},
			err:   `plumber:slot_annotations zzz uses an undeclared slot`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := expandAnnotations(nil, nil, tt.input, macros, nil, nil, nil)
			assert.ErrorContains(t, err, tt.err)
		})
	}
}

func TestStaticMacroContent(t *testing.T) {
	in := "// plumber:context [[ .Params.A.Spec.FQN ]]\n// plumber:shape\n" +
		"[[- if .Params.B ]]\n// plumber:output [[ .Params.B.Name ]].go\n[[- end ]]"
	assert.Equal(t, staticMacroContent(in),
		"// plumber:context _\n// plumber:shape\n// plumber:output _.go")
	plain := "// plumber:shape\n// plumber:output {{ .Type.Name }}.go"
	assert.Equal(t, staticMacroContent(plain), plain)
}

// TestMacrosSkipsGroupWithUnresolvedParamType verifies that a typed plumber:param acts as
// an implicit dependency: a comment group whose param type is not found is skipped (its
// annotations cleared) instead of failing the expansion, and every missing type is listed.
func TestMacrosSkipsGroupWithUnresolvedParamType(t *testing.T) {
	pkg := &model.Package{Path: "example.com/p"}
	comment := &model.CommentGroup{
		Package:  pkg,
		Position: model.Position{Filename: "/p/c.go", Line: 3},
		Annotations: model.Annotations{
			model.NewAnnotation(contract.OptionParam, []string{"A"},
				model.WithNamedArgs(map[string]string{"type": `"./".Missing`})),
			model.NewAnnotation(contract.OptionParam, []string{"B"},
				model.WithNamedArgs(map[string]string{"type": `"./".Other`})),
			model.NewAnnotation("@m", nil),
		},
	}
	pkg.Comments = []*model.CommentGroup{comment}
	macros := []config.MacroConfig{{PlumberMacro: contentMacro("@m", "// plumber:shape")}}

	skipped, err := Macros(nil, []*model.Package{pkg}, macros)
	assert.NilError(t, err)
	assert.Equal(t, len(skipped), 1)
	assert.Assert(t, strings.Contains(skipped[0].Reason, `"example.com/p".Missing`), skipped[0].Reason)
	assert.Assert(t, strings.Contains(skipped[0].Reason, `"example.com/p".Other`), skipped[0].Reason)
	assert.Equal(t, len(comment.Annotations), 0, "skipped group must not produce transformations")
}

// TestResolveParamsMalformedFQNStillFails verifies that only missing types are treated as
// implicit dependencies; malformed FQNs stay errors.
func TestResolveParamsMalformedFQNStillFails(t *testing.T) {
	anns := model.Annotations{model.NewAnnotation(contract.OptionParam, []string{"A"},
		model.WithNamedArgs(map[string]string{"type": `"unterminated`}))}
	_, _, err := ResolveParams(nil, nil, &model.Package{Path: "example.com/p"}, anns)
	assert.Assert(t, err != nil)
	assert.Assert(t, !errors.Is(err, ErrParamTypeUnresolved), err.Error())
}
