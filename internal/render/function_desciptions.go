// Copyright 2024 Outreach Corporation. All Rights Reserved.

// Description: Function descriptions and builders for template functions.
// nolint: lll //Why: Long lines are used for readability in documentation strings.
package render

import (
	"fmt"
	"html/template"
	"maps"

	"github.com/getoutreach/plumber/internal/astx"
	"github.com/getoutreach/plumber/internal/command/shape/contract"
	"github.com/getoutreach/plumber/internal/genius/gen"
	"github.com/getoutreach/plumber/query/model"
)

// EvaluationContext is the context passed to template functions during rendering, containing the overall rendering context,
type EvaluationContext struct {
	Context Context
	Scope   Scope
	Output  string
	Type    *model.Type
}

func FunctionsDescription() (desc contract.FunctionDescriptions, build func(
	context Context, scope Scope, output string) (fm template.FuncMap, dispose func()),
) {
	d := contract.FunctionDescriptors[*EvaluationContext]{
		{
			Description: contract.FunctionDescription{
				Name: "extend",
				Description: `
                    Extend the current scope with additional variables. It is useful for passing multiple variables to a template without having to create a new
                    struct or map. Usually used in combination with template inclusion for readability and loops to pass loop variable into the included template.
                    `,
				Usage: `
                    {{ with $scope := extend $ "Field1" "Value1" "Field2" "Value2" -}}
                        {{template "plumber/command/shape/struct/field/method" $scope -}}
                    {{ end }}
                    `,
			},
			Func: func(c *EvaluationContext) any {
				return extend
			},
		},
		{
			Description: contract.FunctionDescription{
				Name: "file_description",
				Description: `
                    Sets the description comment for the current file. So second code gen pass that is responsible for file header can pick it up and render it as a comment in the generated code.
                    Example:
                    ` + "```golang" + `

                    // Description: This file contains generated code for MyType and its methods.

                    package sample
                    ` + "```" + `
                    `,
				Usage: `{{ file_description "This file contains generated code for MyType and its methods." }}`,
			},
			Func: func(c *EvaluationContext) any {
				return fileDescription(c.Scope)
			},
		},
		{
			Description: contract.FunctionDescription{
				Name: "file_package_description",
				Description: `
                Sets the description comment for the current file's package.
                Example:
                ` + "```golang" + `

                // Package sample contains generated code for MyType and its methods.
                package sample
                ` + "```" + `
                `,
				Usage: `{{ file_package_description "contains generated code for MyType and its methods." }}`,
			},
			Func: func(c *EvaluationContext) any {
				return filePackageDescription(c.Scope)
			},
		},
		{
			Description: contract.FunctionDescription{
				Name: "file_build_constraint",
				Description: `
                    Sets the build constraint for the current file. So second code gen pass that is responsible for file header can pick it up and render it as a go build constraint.
                    Several calls combine their expressions with a logical AND. In inplace mode the constraint is declared on the output file of the transformation unless the file already has a build constraint, which is never changed.
                    Example:
                    ` + "```golang" + `

                    //go:build !goverter

                    package sample
                    ` + "```" + `
                    `,
				Usage: `{{ file_build_constraint "!goverter" }}`,
			},
			Func: func(c *EvaluationContext) any {
				return fileBuildConstraint(c.Scope)
			},
		},
		{
			Description: contract.FunctionDescription{
				Name: "comment_wrap",
				Description: `
                    Render text as wrapped comments.

                    Example:
                    ` + "```golang" + `
                    // This is a long comment
                    //
                    // that needs to be wrapped.
                    ` + "```" + `
                `,
				Usage: `{{ comment_wrap "This is a long comment \n\nthat needs to be wrapped." }}`,
			},
			Func: func(c *EvaluationContext) any {
				return commentWrap
			},
		},
		{
			Description: contract.FunctionDescription{
				Name: "type",
				Description: `
                    Render a type by given type specification. It takes into account the imports and aliases defined in the current context to render the type in the most concise way possible.
                `,
				Usage: `{{ type .Type.Spec }}`,
			},
			Func: func(c *EvaluationContext) any {
				return TypesRenderer(c.Context.GetPkgPath(), c.Context.GetModules(), c.Context.GetPathResolver())
			},
		},
		{
			Description: contract.FunctionDescription{
				Name: "type_variadic",
				Description: `
                    Render the type of a variadic argument: the element type of the slice spec prefixed with "..." ([]T -> ...T).
                    Use it for arguments with .Variadic set (the last argument of a variadic function). Fails for non-slice types.
                `,
				Usage: `{{ if $m.Variadic }}{{ type_variadic $m.Type.Spec }}{{ else }}{{ type $m.Type.Spec }}{{ end }}`,
			},
			Func: func(c *EvaluationContext) any {
				return variadicTypeRenderer(TypesRenderer(c.Context.GetPkgPath(), c.Context.GetModules(), c.Context.GetPathResolver()))
			},
		},
		{
			Description: contract.FunctionDescription{
				Name:        "type_set",
				Description: `Set the current type in the evaluation context. So the methods like type_method_definable can use it.`,
				Usage:       `{{ type_set "MyType" }}`,
			},
			Func: func(c *EvaluationContext) any {
				return typeSet(c.Context, func(t *model.Type) {
					c.Type = t
				})
			},
		},
		{
			Description: contract.FunctionDescription{
				Name: "type_method_definable",
				Description: `
                    Check if a method is undefined or defined within same file as the current output.
					It requires function type_set to set the type first.`,
				Usage: `{{ type_method_definable "MethodName" }}`,
			},
			Func: func(c *EvaluationContext) any {
				return typeMethodUndefined(c.Context, func() *model.Type { return c.Type })
			},
		},
		{
			Description: contract.FunctionDescription{
				Name:        "placeholder",
				Description: `Insert a placeholder in the template so it enables editing within designated area in the output. When generating code with ` + "`inplace`" + ` mode, the placeholder is not rendered.`,
				Usage:       `{{ placeholder "placeholder_name" }}`,
			},
			Func: func(c *EvaluationContext) any {
				return placeholder(c.Scope)
			},
		},
		{
			Description: contract.FunctionDescription{
				Name:        "fragment_start",
				Description: `Renders a start of a fragment. Fragments are similar to placeholders, but allows redefine bigger areas that might contain placeholders.`,
				Usage:       `{{ fragment_start "fragment_name" }}`,
			},
			Func: func(c *EvaluationContext) any {
				return fragmentStart(c.Scope)
			},
		},
		{
			Description: contract.FunctionDescription{
				Name:        "fragment_end",
				Description: `Renderers the end of a fragment.`,
				Usage:       `{{ fragment_end "fragment_name" }}`,
			},
			Func: func(c *EvaluationContext) any {
				return fragmentEnd(c.Scope)
			},
		},
		{
			Description: contract.FunctionDescription{
				Name:        "module_import",
				Description: `Schedules a module for import, so in second pass it will be included in the imports section of the generated file. See module function for more details.`,
				Usage:       `{{ module_import "module_name" }}`,
			},
			Func: func(c *EvaluationContext) any {
				return moduleImport(c.Context)
			},
		},
		{
			Description: contract.FunctionDescription{
				Name: "module_path",
				Description: `
                Returns the resolved module path without scheduling the module for import.
                Use it when you just need to print the module name (e.g. in comments, strings or configuration),
                as opposed to module_import / module which register the module in the imports section.

                It accepts the same paths as the module function (absolute, relative ` + "`../module`" + ` or ` + "`structure:domain.entity`" + `).
                `,
				Usage: `{{ module_path "structure:domain.entity" }}`,
			},
			Func: func(c *EvaluationContext) any {
				return modulePath(c.Context)
			},
		},
		{
			Description: contract.FunctionDescription{
				Name: "module",
				Description: `
                Schedules a module for import, so in second pass it will be included in the imports section of the generated file.
                Additionally, it returns a reference to the module that can be used as helper in rendering the module's types.

                It can accept:
                - absolute path like ` + "`github.com/getoutreach/module`" + ` or ` + "`context`" + `
                - relative path like ` + "`../module`" + ` . The relative path is resolved based on the current output path
                - structure path like ` + "`structure:domain.entity`" + ` that resolves to the module containing the specified structure.
                `,
				Usage: `
                {{ $entity      := module "structure:domain.entity" -}}
                {{ $entity.Ident "TypeName" }}
                `,
			},
			Func: func(c *EvaluationContext) any {
				return module(c.Context)
			},
		},
		{
			Description: contract.FunctionDescription{
				Name: "fqn",
				Description: `
                Crafts the FQN string of a type from a package path and a type name given separately, e.g. ` + "`\"github.com/getoutreach/api\".User`" + `.
                The package path is resolved like in ` + "`module`" + `: absolute, relative (` + "`./`, `../`" + `, resolved against the package being rendered)
                or a structure path (` + "`structure:domain.entity`" + `). Unlike ` + "`module`" + ` it does not schedule the package for import.
                The type name may be a type expression, e.g. ` + "`*User`" + ` or ` + "`[]User`" + `. The result feeds ` + "`type_by_fqn`" + `, ` + "`fqn_exists`" + ` and ` + "`fqn_mask`" + `.
                An empty package path or type name is an error.
                `,
				Usage: `{{ with type_by_fqn (fqn "structure:domain.entity" "Article") }}{{ .Name }}{{ end }}`,
			},
			Func: func(c *EvaluationContext) any {
				if c == nil {
					return fqnOf(nil)
				}
				return fqnOf(c.Context)
			},
		},
		{
			Description: contract.FunctionDescription{
				Name: "fqn_exists",
				Description: `
                Reports whether a type with the given FQN is declared in the inspected packages. Returns true or false.
                The FQN is parsed like in annotations: relative package paths (` + "`./`, `../`" + `) are resolved against the package being rendered
                and structure paths (` + "`structure:domain.entity`" + `) against the configured structures.

                It accepts an optional second argument, a mask, that is applied to the type name before the lookup (see ` + "`fqn_mask`" + `).
                It allows checking whether a type derived from the given one exists, e.g. with mask ` + "`%s_Filter`" + ` the FQN
                ` + "`github.com/getoutreach/api.User`" + ` is looked up as ` + "`github.com/getoutreach/api.User_Filter`" + `. An empty mask is ignored.

                Only declared types match, so pointers, slices and instantiated generics never do. More than one mask or an empty FQN is an error.
                `,
				Usage: `{{ if fqn_exists .Type.Spec.FQN "%s_Filter" }}// User_Filter already exists{{ end }}`,
			},
			Func: func(c *EvaluationContext) any {
				if c == nil {
					return fqnExists(nil)
				}
				return fqnExists(c.Context)
			},
		},
		{
			Description: contract.FunctionDescription{
				Name: "type_by_fqn",
				Description: `
                Returns the declared type (*model.Type) with the given FQN from the inspected packages, so its struct fields, interface methods
                or annotations can be inspected, or nil when there is no such type; use it with ` + "`with`" + ` or ` + "`if`" + `.
                The FQN is parsed like in ` + "`fqn_exists`" + `: relative package paths (` + "`./`, `../`" + `) are resolved against the package being rendered
                and structure paths (` + "`structure:domain.entity`" + `) against the configured structures. It accepts the same optional second
                argument, a mask (see ` + "`fqn_mask`" + `), applied to the type name before the lookup, so a type derived from the given one can be
                resolved, e.g. with mask ` + "`%s_Filter`" + ` the FQN ` + "`github.com/getoutreach/api.User`" + ` is looked up as ` + "`github.com/getoutreach/api.User_Filter`" + `.

                Only declared types match, so pointers, slices and instantiated generics never do (see ` + "`type_resolve`" + ` for those).
                More than one mask or an empty FQN is an error.
                `,
				Usage: `{{ with $f := type_by_fqn .Type.Spec.FQN "%s_Filter" }}{{ range $f.Struct.Fields }}{{ .Name }};{{ end }}{{ end }}`,
			},
			Func: func(c *EvaluationContext) any {
				if c == nil {
					return typeByFQN(nil)
				}
				return typeByFQN(c.Context)
			},
		},
	}
	return d, func(context Context, scope Scope, output string) (fm template.FuncMap, dispose func()) {
		c := &EvaluationContext{
			Context: context,
			Scope:   scope,
			Output:  output,
		}
		return d.ToMap(c), d.Dispose(c)
	}
}

func GenericFunctionsDescription() (desc contract.FunctionDescriptions, funcs template.FuncMap) {
	d := contract.FunctionDescriptors[contract.VoidContext]{
		{
			Description: contract.FunctionDescription{
				Name:        "annotation",
				Description: `Get the annotation with the specified name from an object.`,
				Usage:       `{{ annotation .Type "annotation_name" }}`,
			},
			Func: func(c contract.VoidContext) any {
				return annotation
			},
		},
		{
			Description: contract.FunctionDescription{
				Name:        "annotation_value",
				Description: `Get the value of an annotation with the specified name from an object.`,
				Usage:       `{{ annotation_value .Type "annotation_name" }}`,
			},
			Func: func(c contract.VoidContext) any {
				return AnnotationValue
			},
		},
		{
			Description: contract.FunctionDescription{
				Name: "fqn_mask",
				Description: `
                Derive new FQN from given and mask that will change the name of the type but keep the same package and import path.
                It is useful for rendering types that are related to each other and should be placed in the same package, like filters, parameters, results etc.

                For example, if you have a type ` + "`User`" + ` with FQN ` + "`github.com/getoutreach/api.User`" + `
                and you want to render a filter type for it, you can use mask ` + "`%s_Filter`" + ` to get FQN ` + "`github.com/getoutreach/api.User_Filter`" + ` for the filter type.

                `,
				Usage: `{{ fqn_mask .Type.Spec "%s_Filter" }}`,
			},
			Func: func(c contract.VoidContext) any {
				return func(spec model.TypeSpec, mask string) (string, error) {
					fqn, err := astx.ParseFQN(spec.FQN)
					if err != nil {
						return "", fmt.Errorf("failed to parse FQN: %w", err)
					}
					return fqn.Mask(mask).String(), nil
				}
			},
		},
	}
	return d, d.ToMap(contract.VoidContext{})
}

func GenericFunctions() template.FuncMap {
	_, fm := GenericFunctionsDescription()
	return fm
}

func WithRenderFuncMap(context Context, scope Scope, output string) (opt gen.RenderOptionsFunc, dispose func()) {
	_, build := FunctionsDescription()
	fm, dispose := build(context, scope, output)
	maps.Copy(fm, GenericFunctions())
	return gen.WithFuncMap(fm), dispose
}
