// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file define an expansion function for macros and annotations

// Package expand provides functionality for expanding macro annotations
package expand

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"path"
	"regexp"
	"strings"
	"text/template"

	"github.com/Masterminds/sprig/v3"
	"github.com/getoutreach/plumber/internal/astx/inspect"
	"github.com/getoutreach/plumber/internal/command/shape/config"
	"github.com/getoutreach/plumber/internal/command/shape/contract"
	"github.com/getoutreach/plumber/internal/command/shape/validate"
	"github.com/getoutreach/plumber/internal/genius/gen"
	"github.com/getoutreach/plumber/internal/render"
	"github.com/getoutreach/plumber/query/model"
	"github.com/samber/lo"
)

func Name(v string, t *model.Type) any {
	return v
}

// sourceTemplateData is the context supplied to text/template when expanding
// implied annotation values (those produced by a macro or mixin).
//
// The triggering annotation's positional and named arguments are exposed under
// .Source, the package the annotation is being expanded in is exposed under
// .Package (Name and import Path), and the AST node currently being processed
// is exposed under .Type (a contract.Node, typically *model.Type or
// *model.CommentGroup) so templates may inspect type metadata such as
// `{{ .Type.GetAnnotations }}` or `{{ .Type.GetPosition.Filename }}`.
type sourceTemplateData struct {
	Name    string
	Source  *sourceAnnotationData
	Package sourcePackageData
	Output  outputTemplateData
	Type    any
}

// sourceAnnotationData carries the positional and named arguments of the
// annotation that triggered the expansion (the macro or mixin invocation).
// NamedArgs is a map[string]any (values are strings) so that sprig dict
// functions such as dig can be used on it.
type sourceAnnotationData struct {
	Args      []string
	NamedArgs map[string]any
}

// sourcePackageData exposes the basic identity of the package whose annotations
// are being expanded.
type sourcePackageData struct {
	Name string
	Path string
}

// outputTemplateData is the template context used to expand the value of the
// plumber:output annotation. It exposes the source-file identity components
// commonly needed for naming generated files:
//
//   - .Filename — the full base filename of the source file (e.g. "model.go").
//   - .Name     — the source filename without extension (e.g. "model").
//   - .Ext      — the source file extension including the leading dot (".go").
//
// In addition, the template environment registers a `suffixed` function that
// produces "<.Name>_<suffix><.Ext>" — the equivalent of the legacy
// `{suffix:<str>}` placeholder. Example: `{{ filename_suffixed "filter" }}` evaluates
// to `model_filter.go` when expanding output for `model.go`.
type outputTemplateData struct {
	Filename string
	Name     string
	Ext      string
	Dir      string
}

// earlyActionRe matches an early [[ ]] template action in macro content.
var earlyActionRe = regexp.MustCompile(`\[\[.*?\]\]`)

// staticMacroContent makes macro content parseable without rendering it: early
// [[ ]] actions are replaced by a placeholder value and lines consisting only of
// actions (e.g. [[- if ... ]] / [[- end ]]) are dropped. The result is only suitable
// for introspection (annotation names), not for expansion.
func staticMacroContent(content string) string {
	if !strings.Contains(content, earlyLeftDelim) {
		return content
	}
	lines := strings.Split(content, "\n")
	out := lines[:0]
	for _, l := range lines {
		if strings.Contains(l, earlyLeftDelim) && strings.TrimSpace(earlyActionRe.ReplaceAllString(l, "")) == "" {
			continue
		}
		out = append(out, earlyActionRe.ReplaceAllString(l, "_"))
	}
	return strings.Join(out, "\n")
}

// MacroConfig appends the annotations of the macro content to its annotation list for
// introspection (describe). Early [[ ]] templates are not rendered (no invocation data is
// available); their actions are replaced by placeholders.
func MacroConfig(macro *config.PlumberMacroConfig) {
	annotations := inspect.ParseAnnotationsCommented(staticMacroContent(macro.Content))
	annotations = lo.Map(annotations, func(a model.Annotation, _ int) model.Annotation {
		// We want to preserve the original Args and NamedArgs of the macro annotation on the
		// implied annotations so that they can be used as template data in the deferred expansion stage.
		return model.NewAnnotation(
			a.Name, a.Args,
			model.WithNamedArgs(a.NamedArgs),
		)
	})

	for _, a := range annotations {
		macro.Annotations = append(macro.Annotations, config.AnnotationConfig{
			Name:      a.Name,
			Args:      a.Args,
			NamedArgs: a.NamedArgs,
		})
	}
}

// Macros replaces macro annotations with their defined annotation lists on all nodes
// across all packages. This runs before Walk and buildTransformers so that macros can inject
// entry-point annotations like plumber:derive or plumber:shape.
// Macro invocation arguments are validated against the macro's schema (if defined)
// before expansion.
//
// For free-floating comment groups the plumber:param annotations are resolved first
// (resolver is used for structure package paths); the resolved params are stored on
// the comment group, exposed to [[ ]] templates of macro content as .Params and
// validated against the params declared by the invoked macros.
//
// A typed plumber:param is an implicit dependency of its comment group: when a param
// type is not found the whole group is skipped (its annotations are cleared so no
// transformation, context or query is built from it) and returned in skipped instead of
// failing the expansion.
func Macros(
	resolver contract.StructurePathResolver, pkgs []*model.Package, macros []config.MacroConfig,
) (skipped []SkippedGroup, err error) {
	macroMap := make(map[string]*config.PlumberMacroConfig, len(macros))
	for i := range macros {
		if macros[i].PlumberMacro != nil {
			macroMap[macros[i].PlumberMacro.Name] = macros[i].PlumberMacro
		}
	}

	// Pre-compile JSON Schemas for macros that define them so that invocation
	// arguments can be validated before expansion.
	macroSchemas, err := compileMacroSchemas(macroMap)
	if err != nil {
		return nil, fmt.Errorf("compiling macro schemas: %w", err)
	}

	expandNode := func(pkg *model.Package, node model.Node, anns model.Annotations) (model.Annotations, error) {
		if slot := anns.Find(contract.OptionSlot); slot != nil {
			return nil, fmt.Errorf("%s at %s is only allowed in free-floating comment groups",
				contract.OptionSlot, node.GetPosition())
		}
		expanded, _, err := expandAnnotations(pkg, node, anns, macroMap, macroSchemas, nil, nil)
		return expanded, err
	}

	for _, pkg := range pkgs {
		for _, typ := range pkg.Types {
			anns, err := expandNode(pkg, typ, typ.TypeNode.Annotations)
			if err != nil {
				return nil, err
			}
			typ.TypeNode.Annotations = anns
		}
		for _, fun := range pkg.Functions {
			anns, err := expandNode(pkg, fun, fun.TypeNode.Annotations)
			if err != nil {
				return nil, err
			}
			fun.TypeNode.Annotations = anns
		}
		for _, v := range pkg.Vars {
			anns, err := expandNode(pkg, v, v.TypeNode.Annotations)
			if err != nil {
				return nil, err
			}
			v.TypeNode.Annotations = anns
		}
		for _, c := range pkg.Consts {
			anns, err := expandNode(pkg, c, c.TypeNode.Annotations)
			if err != nil {
				return nil, err
			}
			c.TypeNode.Annotations = anns
		}
		for _, comment := range pkg.Comments {
			params, names, err := ResolveParams(resolver, pkgs, pkg, comment.Annotations)
			if errors.Is(err, ErrParamTypeUnresolved) {
				skipped = append(skipped, SkippedGroup{Position: comment.GetPosition(), Reason: err.Error()})
				comment.Annotations = nil
				comment.Params = nil
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("comment group at %s: %w", comment.GetPosition(), err)
			}
			comment.Params = params
			anns, invoked, err := expandAnnotations(pkg, comment, comment.Annotations, macroMap, macroSchemas, params, names)
			if err != nil {
				return nil, fmt.Errorf("comment group at %s: %w", comment.GetPosition(), err)
			}
			if err := validateUnknownParams(invoked, names); err != nil {
				return nil, fmt.Errorf("comment group at %s: %w", comment.GetPosition(), err)
			}
			comment.Annotations = anns
		}
	}
	return skipped, nil
}

// SkippedGroup is a free-floating comment group skipped by Macros because of an unmet
// implicit dependency (a plumber:param type not found in the inspected packages).
type SkippedGroup struct {
	Position model.Position
	Reason   string
}

// compileMacroSchemas compiles JSON Schema definitions from macro configs into
// a map keyed by macro name. Macros without a schema are omitted.
func compileMacroSchemas(macroMap map[string]*config.PlumberMacroConfig) (map[string]*validate.CompiledSchema, error) {
	schemas := make(map[string]*validate.CompiledSchema, len(macroMap))
	for name, macro := range macroMap {
		if macro.Schema == nil {
			continue
		}
		cs, err := validate.CompileSchema(name, macro.Schema)
		if err != nil {
			return nil, err
		}
		if cs != nil {
			schemas[name] = cs
		}
	}
	return schemas, nil
}

// expandAnnotations replaces any annotation whose name matches a macro with the macro's
// defined annotation list, preserving the order of non-macro annotations. The
// macro's Args and NamedArgs values are intentionally NOT template-expanded here
// — they are appended verbatim and each child annotation records the triggering
// macro annotation via ImpliedBy. Template expansion is deferred to a later stage
// (see TransformerAnnotations) so that both macro- and mixin-implied annotations
// can be expanded uniformly using their ImpliedBy reference as the data source.
//
// Before expansion, the macro invocation's positional and named arguments are
// validated against the macro's compiled JSON Schema (if one was provided in the
// macro configuration). Validation failures cause an immediate error.
//
// The pkg argument is preserved for symmetry and future use but is no longer
// consulted here since no template execution occurs at this stage.
func Annotations(
	pkg *model.Package, annotations model.Annotations, macroMap map[string]*config.PlumberMacroConfig,
	schemas map[string]*validate.CompiledSchema,
) (model.Annotations, error) {
	expanded, _, err := expandAnnotations(pkg, nil, annotations, macroMap, schemas, nil, nil)
	return expanded, err
}

// expandAnnotations implements Annotations for a node holding the annotations. It
// additionally renders macro content with the early [[ ]] delimiters (data: .Params,
// .Source, .Package and .Type = node), validates the provided params against each
// invoked macro's declaration and returns the invoked macros.
func expandAnnotations(
	pkg *model.Package, node model.Node, annotations model.Annotations, macroMap map[string]*config.PlumberMacroConfig,
	schemas map[string]*validate.CompiledSchema, params map[string]any, paramNames []string,
) (model.Annotations, []*config.PlumberMacroConfig, error) {
	return expandAnnotationsNested(pkg, node, annotations, macroMap, schemas, params, paramNames, nil)
}

// maxMacroDepth limits the nesting of macros invoking other macros.
const maxMacroDepth = 16

// expandAnnotationsNested expands macro invocations recursively: annotations implied by a
// macro (its annotations list and rendered content) may invoke other macros, which are
// expanded in place. stack holds the names of the macros currently being expanded and is
// used to detect cycles.
func expandAnnotationsNested(
	pkg *model.Package, node model.Node, annotations model.Annotations, macroMap map[string]*config.PlumberMacroConfig,
	schemas map[string]*validate.CompiledSchema, params map[string]any, paramNames []string, stack []string,
) (model.Annotations, []*config.PlumberMacroConfig, error) {
	var (
		expanded model.Annotations
		invoked  []*config.PlumberMacroConfig
	)
	annotations, slots, err := collectSlots(annotations, macroMap)
	if err != nil {
		return nil, nil, err
	}
	for i := range annotations {
		ann := annotations[i]
		macro, ok := macroMap[ann.Name]
		// let's not filter it out
		expanded = append(expanded, ann)
		if !ok {
			continue
		}
		if err := validateSlots(macro, slots[i]); err != nil {
			return nil, nil, err
		}
		if lo.Contains(stack, macro.Name) {
			return nil, nil, fmt.Errorf("macro cycle: %s -> %s", strings.Join(stack, " -> "), macro.Name)
		}
		if len(stack) >= maxMacroDepth {
			return nil, nil, fmt.Errorf("macro nesting exceeds %d levels: %s -> %s",
				maxMacroDepth, strings.Join(stack, " -> "), macro.Name)
		}
		invoked = append(invoked, macro)

		// Validate macro invocation arguments against the macro's JSON Schema
		// before expanding. This catches invalid arguments early.
		if cs, hasSchema := schemas[ann.Name]; hasSchema {
			if err := validate.Annotation(ann, cs); err != nil {
				return nil, nil, fmt.Errorf("macro %q: %w", ann.Name, err)
			}
		}
		if err := validateMacroParams(macro, paramNames); err != nil {
			return nil, nil, err
		}

		// Capture a stable pointer to the triggering annotation that subsequent
		// expansion outputs can reference via ImpliedBy. We allocate a copy so the
		// referent's lifetime is independent of the input slice's storage.
		trigger := ann

		var contentAnnotations model.Annotations
		if macro.Content != "" {
			if params == nil {
				params = map[string]any{}
			}
			var holder any
			if node != nil {
				holder = node
			}
			content, err := renderMacroContent(macro.Name, macro.Content, earlyTemplateData{
				Params:  params,
				Source:  &sourceAnnotationData{Args: ann.Args, NamedArgs: model.NamedArgsTemplateData(ann.NamedArgs)},
				Package: packageTemplateData(pkg),
				Type:    holder,
			})
			if err != nil {
				return nil, nil, err
			}
			contentAnnotations = inspect.ParseAnnotationsCommented(content)
			contentAnnotations = lo.Map(contentAnnotations, func(a model.Annotation, _ int) model.Annotation {
				// We want to preserve the original Args and NamedArgs of the macro annotation on the
				// implied annotations so that they can be used as template data in the deferred expansion stage.
				return model.NewAnnotation(
					a.Name, a.Args,
					model.WithNamedArgs(a.NamedArgs),
					model.WithImpliedBy(trigger),
					model.WithSource(ann.Source),
					model.WithDocLine(ann.DocLine),
				)
			})
		}

		var implied model.Annotations
		for _, macroAnn := range macro.Annotations {
			implied = append(implied, model.NewAnnotation(
				macroAnn.Name, macroAnn.Args,
				model.WithNamedArgs(macroAnn.NamedArgs),
				model.WithImpliedBy(trigger),
				model.WithSource(ann.Source),
				model.WithDocLine(ann.DocLine),
			))
		}
		implied = append(implied, contentAnnotations...)

		// Route the caller's slot annotations into the macro body.
		implied, err := fillSlots(macro, implied, slots[i])
		if err != nil {
			return nil, nil, err
		}

		// Nested macros: implied annotations may invoke other macros.
		nested, nestedInvoked, err := expandAnnotationsNested(
			pkg, node, implied, macroMap, schemas, params, paramNames, append(append([]string{}, stack...), macro.Name))
		if err != nil {
			return nil, nil, err
		}
		expanded = append(expanded, nested...)
		invoked = append(invoked, nestedInvoked...)
	}
	return expanded, invoked, nil
}

// expandTemplateSlice applies template expansion to each element in a string
// slice, returning a new slice with all templates resolved.
func expandTemplateSlice(
	structurePathResolver contract.StructurePathResolver,
	scope render.Scope, node model.Node,
	values []string, data sourceTemplateData, context string,
) ([]string, error) {
	if len(values) == 0 {
		return values, nil
	}
	result := make([]string, len(values))
	for i, v := range values {
		expanded, err := expandTemplateStr(structurePathResolver, scope, node, v, data, fmt.Sprintf("%s/args[%d]", context, i))
		if err != nil {
			return nil, err
		}
		result[i] = expanded
	}
	return result, nil
}

// expandTemplateMap applies template expansion to each value in a string map,
// returning a new map with all templates resolved. Keys are not expanded.
func expandTemplateMap(
	structurePathResolver contract.StructurePathResolver,
	scope render.Scope,
	node model.Node,
	values map[string]string,
	data sourceTemplateData, context string,
) (map[string]string, error) {
	if len(values) == 0 {
		return values, nil
	}
	result := make(map[string]string, len(values))
	for k, v := range values {
		expanded, err := expandTemplateStr(structurePathResolver, scope, node, v, data, fmt.Sprintf("%s/namedArgs[%s]", context, k))
		if err != nil {
			return nil, err
		}
		result[k] = expanded
	}
	return result, nil
}

// packageTemplateData converts a *model.Package into the small struct exposed under
// .Package in templates. A nil package yields an empty struct.
func packageTemplateData(pkg *model.Package) sourcePackageData {
	if pkg == nil {
		return sourcePackageData{}
	}
	return sourcePackageData{
		Name: pkg.Name,
		Path: pkg.Path,
	}
}

// expandTemplateStr parses and executes s as a text/template against data.
// If s contains no template delimiters it is returned as-is.
func expandTemplateStr(
	structurePathResolver contract.StructurePathResolver,
	scope render.Scope, node model.Node,
	s string, data sourceTemplateData, name string,
) (string, error) {
	if !strings.Contains(s, "{{") {
		return s, nil
	}

	pos := node.GetPosition()

	payload := map[any]any{
		"Name":    data.Name,
		"Output":  data.Output,
		"Package": data.Package,
		"Type":    data.Type,
		"Source":  data.Source,
	}

	maps.Copy(payload, scope)

	pos.Filename = path.Base(pos.Filename)

	fm, dispose := WithRenderFuncMap(node, structurePathResolver, data)
	defer dispose()

	tmpl, err := template.New(name).
		Option("missingkey=error").
		Funcs(render.GenericFunctions()).
		Funcs(sprig.TxtFuncMap()).
		Funcs(gen.BaseFuncMap).
		Funcs(fm).
		Parse(s)

	if err != nil {
		return "", fmt.Errorf("parsing template %q: %w", s, err)
	}

	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, payload); err != nil {
		return "", fmt.Errorf("executing template %q: %w", s, err)
	}

	return buf.String(), nil
}
