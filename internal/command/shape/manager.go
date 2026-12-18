// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file implements the GeneratorManager and InplaceManager for orchestrating shape transformations and rendering outputs.

package shape

import (
	"fmt"
	"path"
	"strconv"
	"strings"

	"github.com/dave/dst"
	"github.com/dave/dst/decorator"
	"github.com/dave/dst/decorator/resolver/goast"
	"github.com/getoutreach/plumber/internal/astx"
	"github.com/getoutreach/plumber/internal/command/shape/contract"
	"github.com/getoutreach/plumber/internal/command/shape/render"
	"github.com/getoutreach/plumber/internal/command/shape/render/view"
	"github.com/getoutreach/plumber/internal/command/template"
	"github.com/getoutreach/plumber/internal/genius/gen"
	baserender "github.com/getoutreach/plumber/internal/render"
	"github.com/getoutreach/plumber/query/model"
	"github.com/samber/lo"
)

// buildContext constructs the rendering context for a given transformation, populating it with the package path, module register,
// type wrapper, and output path based on the provided configuration and package information.
func buildContext(
	cfg *Config,
	ctx *contract.ShapingContext,
	modules *baserender.ModuleRegister,
	pkgs []*model.Package,
	pkg *model.Package, output string,
) (*render.Context, error) {
	rc := baserender.NewRenderContext(modules, pkg, output)
	rc.PathResolver = ctx.StructurePathResolver.ResolvePackagePath
	rc.Packages = pkgs

	context := &render.Context{
		ContextCloner: rc,
		Wrapper:       NewTypeWrapper(cfg),
		Packages:      pkgs,
	}
	names := lo.Map(cfg.Templates.Global, func(t template.ContentConfig, _ int) string {
		return t.Name
	})

	opts, err := ctx.TemplateLoader.Load("", names...)
	if err != nil {
		return context, err
	}
	context.WithPriorityRenderOptions(opts...)

	return context, nil
}

// transformationContext is a helper function that builds the rendering context for a given transformation,
// loading any necessary templates based on the transformer's annotations and the shaping context's template loader.
func transformationContext(cfg *Config, context *render.Context, ctx *contract.ShapingContext, t *Transformation) (*render.Context, error) {
	// load annotations templates
	names := t.Transformer.GetAnnotations().FindAll(contract.OptionTemplate).FlatArgs()

	opts, err := ctx.TemplateLoader.Load("", names...)
	if err != nil {
		return context, err
	}
	context.WithPriorityRenderOptions(opts...)

	return context, nil
}

// GeneratorManager is responsible for rendering transformations and generating new output files based on the specified output package path.
type GeneratorManager struct {
	output  string
	Package *model.Package
	cfg     *Config
}

// NewGeneratorManager creates a new instance of GeneratorManager with the specified configuration, package path, and output path.
func NewGeneratorManager(cfg *Config, pkg *model.Package, output string) *GeneratorManager {
	return &GeneratorManager{
		output:  output,
		Package: pkg,
		cfg:     cfg,
	}
}

// managerRender is a helper function that performs the rendering of transformations for both
// GeneratorManager and InplaceManager, handling the common logic of building the context, running transformations,
// and finalizing the output.
func managerRender(
	ctx *contract.ShapingContext,
	cfg *Config,
	pkgs []*model.Package,
	pkgPath string,
	opener gen.MemoryFileOpener,
	transformations []Transformation,
	scope baserender.Scope,
	output string,
) ([]*baserender.Output, error) {
	pkg, ok := lo.Find(pkgs, func(p *model.Package) bool {
		return p.Path == pkgPath
	})
	if !ok {
		pkg = &model.Package{
			Path: pkgPath,
		}
	}
	// Defensive: ensure Dir is set so downstream consumers (e.g. Merge ->
	// findOrCreateOutputFile) can reconstruct an absolute filesystem path even when
	// the package was synthesised on-the-fly or pulled from a list that wasn't
	// previously inflated.
	pkg.EnsureDir()

	context, err := buildContext(cfg, ctx, baserender.NewModuleRegister(), pkgs, pkg, output)
	if err != nil {
		return nil, err
	}

	var contents []string

	output, ok = runTransformations(ctx, cfg, pkgs, context, gen.NewBufferFileOpener(), scope, transformations, func(content string) {
		contents = append(contents, content)
	})
	if !ok {
		return nil, contract.ErrTransformerRender
	}

	for _, t := range transformations {
		ctx.TransformerOutput(t.Transformer, output)
	}

	o, err := render.Finalize(context, scope, contents, output, opener)
	if err != nil {
		return nil, fmt.Errorf("error during finalization: %w", err)
	}
	return []*baserender.Output{o}, nil
}

// Render implements the Manager interface for GeneratorManager, orchestrating the rendering of transformations and generating
// new output files based on the specified output package path.
func (m *GeneratorManager) Render(
	ctx *contract.ShapingContext,
	pkgs []*model.Package,
	transformations []Transformation,
) ([]*baserender.Output, error) {
	var (
		scope = baserender.Scope{
			"Mode": baserender.ModeGenerated,
		}
		opener = gen.NewSystemFileOpener()
	)

	return managerRender(ctx, m.cfg, pkgs, m.Package.Path, opener, transformations, scope, m.output)
}

// InplaceManager is responsible for rendering transformations and merging the generated content into
// existing source files based on the specified output package path.
type InplaceManager struct {
	output string
	//pkgPath string
	cfg *Config

	Package *model.Package
}

// NewInplaceManager creates a new instance of InplaceManager with the specified configuration, package path, and output path.
func NewInplaceManager(cfg *Config, pkg *model.Package, output string) *InplaceManager {
	return &InplaceManager{
		output: output,
		//pkgPath: pkgPath,
		Package: pkg,
		cfg:     cfg,
	}
}

// Render implements the Manager interface for InplaceManager, orchestrating the rendering of transformations and merging
// the generated content into existing source files based on the specified output package path.
func (m *InplaceManager) Render(
	ctx *contract.ShapingContext,
	pkgs []*model.Package,
	transformations []Transformation,
) ([]*baserender.Output, error) {
	var (
		scope = baserender.Scope{
			"Mode": baserender.ModeInPlace,
		}
	)

	// Make sure the package's filesystem directory has been resolved before any
	// downstream consumer (e.g. Merge -> findOrCreateOutputFile) needs it.
	m.Package.EnsureDir()

	outputs := make([]*baserender.Output, 0)

	modules := baserender.NewModuleRegister()

	for _, t := range transformations {
		err := func(t Transformation) error {
			var (
				opener = gen.NewBufferFileOpener()
			)
			context, err := buildContext(m.cfg, ctx, modules, pkgs, m.Package, m.output)
			if err != nil {
				return err
			}

			var content string

			// Every transformation declares its own file level data (build constraint,
			// descriptions): it must not leak from the previous transformation.
			scope["File"] = baserender.Scope{}

			_, ok := runTransformations(ctx, m.cfg, pkgs, context, opener, scope, []Transformation{t}, func(c string) {
				content = c
			})
			if !ok {
				return nil
			}

			filename := path.Join(m.Package.Path, "plumber_inplace_helper.go")

			o, err := render.Finalize(context, scope, []string{content}, filename, opener)
			if err != nil {
				return fmt.Errorf("error during finalization: %w", err)
			}

			dec := decorator.NewDecoratorWithImports(nil, m.Package.Package.PkgPath, goast.New())

			f, err := dec.Parse(o.Content)
			if err != nil {
				return &contract.SyntaxError{
					Content: string(o.Content),
					Err:     fmt.Errorf("failed to parse generated content for transformation %q: %w", t.Transformer.GetName(), err),
				}
			}
			mergedFiles, err := Merge(m.Package, f, t.Transformer.Output(),
				MergeOption{
					PreferOutput:    t.Transformer.OutputExplicit(),
					BuildConstraint: requestedBuildConstraint(scope),
				})
			if err != nil {
				return fmt.Errorf("failed to merge generated content for transformation %q: %w", t.Transformer.GetName(), err)
			}

			if len(mergedFiles) == 0 {
				ctx.TransformerInfo(
					t.Transformer,
					fmt.Sprintf("no elements found, nothing was merged in for transformation %q", t.Transformer.Output()),
				)
			}

			applyBuildConstraint(ctx, t, m.Package, mergedFiles, scope)

			// A single transformation may touch multiple files (struct in one file,
			// method in another, missing entity creating a new file, ...). Emit one
			// output per modified file so each is restored independently.
			for _, existingFile := range mergedFiles {
				filename = m.Package.Package.Decorator.Filenames[existingFile]
				ctx.TransformerOutput(t.Transformer, filename)
				outputs = append(outputs, &baserender.Output{
					Filename: filename,
					Modules:  modules,
					Package:  m.Package,
					Dst: &baserender.DstOutput{
						File:    existingFile,
						Package: m.Package.Package,
					},
				})
			}
			return nil
		}(t)
		if err != nil {
			ctx.TransformerError(t.Transformer, t.Node, err)
		}
	}
	//
	return outputs, nil
}

// requestedBuildConstraint returns the //go:build expression requested through
// file_build_constraint by the last rendered transformation, "" when none.
func requestedBuildConstraint(scope baserender.Scope) string {
	file, _ := scope["File"].(baserender.Scope)
	lines, _ := file["BuildConstraintLines"].([]string)
	if len(lines) == 0 {
		return ""
	}
	return strings.TrimSpace(strings.TrimPrefix(lines[0], "//go:build"))
}

// applyBuildConstraint declares the build constraint requested by the transformation
// (file_build_constraint) on its output file. The inplace merge copies declarations
// only, so the file header rendered into the helper file would otherwise be lost. Only
// the output file is touched, never the other files the merge modified (they hold
// hand-written code), and a build constraint already present in the file is never
// changed.
func applyBuildConstraint(
	ctx *contract.ShapingContext, t Transformation, pkg *model.Package, merged []*dst.File, scope baserender.Scope,
) {
	file, _ := scope["File"].(baserender.Scope)
	lines, _ := file["BuildConstraintLines"].([]string)
	if len(lines) == 0 {
		return
	}
	wanted := path.Base(t.Transformer.Output())
	for _, f := range merged {
		if path.Base(pkg.Package.Decorator.Filenames[f]) != wanted {
			continue
		}
		if has, existing := astx.HasBuildConstraint(f.Decs.Start.All()); has {
			if existing != strings.TrimPrefix(lines[0], "//go:build ") {
				ctx.TransformerInfo(t.Transformer, fmt.Sprintf(
					"keeping the build constraint %q of %q, requested %q", existing, wanted, lines[0]))
			}
			return
		}
		// The constraint must be followed by a blank line to not become a doc comment.
		decs := append(append([]string{}, lines...), "\n")
		f.Decs.Start.Prepend(decs...)
		return
	}
}

// runTransformations executes the provided transformations in order, handling the common logic of inflating custom scope variables,
func runTransformations(
	ctx *contract.ShapingContext,
	cfg *Config,
	pkgs []*model.Package,
	state *render.Context,
	opener gen.MemoryFileOpener,
	scope baserender.Scope,
	transformations []Transformation, contentFunc func(string),
) (output string, ok bool) {
	ok = true
	for _, t := range transformations {
		err := func(t Transformation) error {
			if err := inflateCustomScope(ctx, t.Transformer, pkgs, scope); err != nil {
				return err
			}
			scope["Params"] = t.Transformer.GetParams()
			scope["Subject"] = view.Annotable{
				Annotations: t.Transformer.GetAnnotations(),
			}

			// plumber:depends_on is evaluated before rendering by executeTransformations,
			// so only transformations whose dependencies resolve reach this point.

			ignores := state.Ignores
			if ignores == nil {
				ignores = render.NewIgnores(t.Transformer.GetAnnotations().FindAll(contract.OptionIgnore).Values())
			}

			ctxPtr, err := transformationContext(cfg, state.WithIgnores(ignores), ctx, &t)
			if err != nil {
				return fmt.Errorf("error building transformation context for transformer %q: %w", t.Transformer.GetName(), err)
			}

			// The node is not a type for transformations of a package-only plumber:context.
			tp, _ := t.Node.(*model.Type)
			scope["Context"] = contextScope(t.Transformer)
			content, err := t.Transformer.Render(ctxPtr, tp, scope, t.Transformer.Output(), opener)
			if err != nil {
				ctx.TransformerError(t.Transformer, t.Node, err)
			}
			contentFunc(content)
			return nil
		}(t)
		if err != nil {
			ok = false
			ctx.TransformerError(t.Transformer, t.Node, err)
			continue
		}
		// Collect plumber:notify annotations and forward them to the notification registry.
		collectNotifications(ctx, t)
		// Output was expanded
		output = t.Transformer.Output()
	}
	return output, ok
}

// contextScope returns the .Scope.Context value of a transformation: the package targeted
// by a package-only or collective plumber:context (nil otherwise) and, for a collective
// one, the matched types.
func contextScope(transformer Transformer) baserender.Scope {
	scope := baserender.Scope{"Package": transformer.GetContextPackage()}
	if transformer.IsCollective() {
		scope["Types"] = transformer.GetContextTypes()
	}
	return scope
}

// unmetDependency evaluates every plumber:depends_on annotation on the transformer and
// returns the FQN of the first dependency that does not resolve to a type within the
// inspected packages, or "" when every dependency resolves (or none is declared). An
// error is returned for malformed annotations (missing argument or invalid FQN),
// mirroring the behavior of inflateCustomScope.
func unmetDependency(ctx *contract.ShapingContext, transformer Transformer, pkgs []*model.Package) (string, error) {
	for _, da := range transformer.GetAnnotations().FindAll(contract.OptionDependsOn) {
		fqnStr := da.Value()
		if fqnStr == "" {
			return "", fmt.Errorf("plumber:depends_on annotation requires a type FQN argument")
		}

		fqn, err := resolveFQN(ctx, transformer, fqnStr)
		if err != nil {
			return "", err
		}

		if model.Packages(pkgs).TypeByFQN(fqn) == nil {
			return fqn.String(), nil
		}
	}
	return "", nil
}

// inflateCustomScope resolves all plumber:scope annotations on the transformer
// and populates scope["Custom"] with the resolved *model.Type values keyed by name.
func inflateCustomScope(ctx *contract.ShapingContext, transformer Transformer, pkgs []*model.Package, scope baserender.Scope) error {
	scopeAnnotations := transformer.GetAnnotations().FindAll(contract.OptionScope)
	if len(scopeAnnotations) == 0 {
		// Reset so that values of a previous transformation sharing the scope do not leak.
		scope["Custom"] = map[string]any{}
		return nil
	}
	custom := make(map[string]any)
	for _, sa := range scopeAnnotations {
		if len(sa.Args) == 0 {
			return fmt.Errorf("plumber:scope annotation requires a name argument")
		}
		name := sa.Args[0]
		fqnStr, hasType := sa.NamedArgs["type"]
		value, hasValue := sa.NamedArgs["value"]

		optional, err := scopeOptional(sa)
		if err != nil {
			return fmt.Errorf("plumber:scope %q: %w", name, err)
		}

		switch {
		case hasType:
			if optional && strings.TrimSpace(fqnStr) == "" {
				// Optional scope with an empty type (e.g. an unset macro argument).
				custom[name] = nil
				continue
			}
			fqn, err := resolveFQN(ctx, transformer, fqnStr)
			if err != nil {
				return fmt.Errorf("failed to resolve FQN %q for plumber:scope %q: %w", fqnStr, name, err)
			}

			resolved := model.Packages(pkgs).TypeByFQN(fqn)
			if resolved == nil {
				if optional {
					custom[name] = nil
					continue
				}
				return fmt.Errorf("type %q not found in packages for plumber:scope %q", fqnStr, name)
			}
			custom[name] = resolved
		case hasValue:
			custom[name] = value
		default:
			return fmt.Errorf("plumber:scope annotation %q requires either a type= or value= named argument", name)
		}
	}
	scope["Custom"] = custom
	return nil
}

// scopeOptional reports whether a plumber:scope annotation is marked optional=true.
// An optional scope whose type is empty or not found in the inspected packages is set
// to nil instead of failing; malformed FQNs and structure path errors still fail.
func scopeOptional(a model.Annotation) (bool, error) {
	v, ok := a.NamedArgs["optional"]
	if !ok || v == "" {
		return false, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("invalid optional=%q, expected true or false", v)
	}
	return b, nil
}

// resolveFQN parses fqnStr, resolving relative package paths against the package holding
// the annotations: the transformer's source package when plumber:context relative_to moved
// the output elsewhere, otherwise the output package (which is then the same package).
func resolveFQN(ctx *contract.ShapingContext, transformer Transformer, fqnStr string) (*astx.FQN, error) {
	var resolveErr error

	basePkgPath := transformer.GetSourcePackagePath()
	if basePkgPath == "" {
		basePkgPath = transformer.GetPackage().Path
	}

	fqn, err := astx.ParseRelativeFQN(basePkgPath, fqnStr, func(pkgPath, typeName string) (replacement string, ok bool) {
		resolvedPath, err := ctx.StructurePathResolver.ResolvePackagePath(pkgPath)
		if err != nil {
			resolveErr = err
			return "", false
		}
		return resolvedPath, resolvedPath != pkgPath
	})
	if resolveErr != nil {
		return nil, fmt.Errorf("resolveFQN: failed to resolve structure path during FQN parsing: %w", resolveErr)
	}
	if err != nil {
		return nil, fmt.Errorf("resolveFQN: failed to parse FQN %q: %w", fqnStr, err)
	}
	return fqn, nil
}

// collectNotifications checks the transformer for plumber:notify annotations and
// forwards each one to the notification registry on the ShapingContext. Each
// notification's first positional argument is the handler name; named arguments
// are passed through as-is.
func collectNotifications(ctx *contract.ShapingContext, t Transformation) {
	if ctx.Notifications == nil {
		return
	}
	notifyAnnotations := t.Transformer.GetAnnotations().FindAll(contract.OptionNotify)
	for _, na := range notifyAnnotations {
		if len(na.Args) == 0 {
			ctx.TransformerInfo(t.Transformer, "plumber:notify annotation missing handler name, skipping")
			continue
		}
		handlerName := na.Args[0]
		ctx.HandlerTriggered(handlerName, t.Transformer, t.Node)
		ctx.Notifications.Notify(handlerName, na.NamedArgs)
	}
}
