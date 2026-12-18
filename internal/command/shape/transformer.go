// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file defines the Transformer interface and concrete Shaper and
// DeriveTransformer implementations for rendering annotated types.

package shape

import (
	"fmt"
	"maps"
	"path"
	"strings"

	"github.com/dave/dst"
	"github.com/getoutreach/plumber/internal/command/shape/contract"
	"github.com/getoutreach/plumber/internal/command/shape/expand"
	"github.com/getoutreach/plumber/internal/command/shape/render"
	"github.com/getoutreach/plumber/internal/genius/gen"
	baserender "github.com/getoutreach/plumber/internal/render"
	"github.com/getoutreach/plumber/query/model"
	"github.com/samber/lo"
)

// defaultOptions defines the set of annotation options that are allowed for shape and derive transformers.
var defaultOptions = []string{
	contract.OptionTemplate,
	contract.OptionIgnore,
	contract.OptionContext,
	contract.OptionComment,
	contract.OptionName,
	contract.OptionFilter,
	contract.OptionMixin,
	contract.OptionOutput,
	contract.OptionMode,
	contract.OptionFieldWrapper,
	contract.OptionReceiver,
	contract.OptionScope,
	contract.OptionDependsOn,
	contract.OptionNotify,
}

// Transformer defines the interface for transforming annotated nodes in the AST, such as struct types,
// into generated code based on specified annotations and options.
type Transformer interface {
	contract.Annotable
	contract.Transformer
	// Accepts(annotation string) bool
	// Add(annotation model.Annotation)
	// Validate(packager contract.Packager) error
	// GetPosition() model.Position
	GetOptions() model.Annotation
	// SetParams sets the plumber:param values of the comment group the transformer
	// was built from; GetParams returns them (never nil).
	SetParams(params map[string]any)
	GetParams() map[string]any
	// SetOutputBase overrides the directory a relative plumber:output (and the
	// output filename template data) is resolved against. It is set from the
	// relative_to named argument of plumber:context; empty keeps the default (the
	// directory of the file holding the annotations). sourcePackagePath is the
	// import path of the package holding the annotations.
	SetOutputBase(dir, sourcePackagePath string)
	// GetSourcePackagePath returns the import path of the package holding the
	// annotations when an output base override is active, otherwise "". Relative
	// FQNs in plumber:scope / plumber:depends_on are resolved against it so they
	// stay relative to the annotation rather than to the output package.
	GetSourcePackagePath() string
	// SetContextPackage sets the package targeted by a package-only plumber:context
	// (no type); GetContextPackage returns it, nil when the transformation has none.
	SetContextPackage(pkg *model.Package)
	GetContextPackage() *model.Package
	// SetContextTypes marks the transformation collective (plumber:context ... collect=true)
	// and sets the types selected by the matcher; GetContextTypes returns them and
	// IsCollective tells whether the transformation is collective, even without types.
	SetContextTypes(types []*model.Type)
	GetContextTypes() []*model.Type
	IsCollective() bool
	// Output() string
	// GetName() string
	// Mode() string
	Expand(ctx *contract.ShapingContext, pkgs []*model.Package, node model.Node, scope baserender.Scope, singularNames map[string]bool) error
	Render(context *render.Context, tp *model.Type, scope baserender.Scope, output string, opener gen.MemoryFileOpener) (string, error)
}

// defaultValues defines the default values for certain annotation options when they are not explicitly provided.
var defaultValues = map[string]string{
	contract.OptionMode: "generated",
}

// Node represents a node in the AST that can be transformed by a Transformer, such as a struct or interface type.
type Node interface {
	contract.Annotable
	GetPosition() model.Position
}

// Transformation represents a single transformation to be applied to a node,
// including the node itself, the transformer to be applied, and the path information for the output file.
type Transformation struct {
	Node        model.Node
	Transformer Transformer
	// Key is a stable identity of the transformation across re-inspections within a
	// run (see assignTransformationKeys). It is used by the cascade to tell
	// transformations that already ran from new or previously skipped ones.
	Key string
	//Path        Pathinfo
}

// Pathinfo represents the information about the output path for a generated file,
// including the filename, relative path, base directory, and package name.
type Pathinfo struct {
	Filename string
	RelPath  string
	BaseDir  string
	Package  string
}

// ManagerOutput represents the output of a Manager's Render method,
// including the generated output, the corresponding dst.File, the Manager that produced it, and the raw content bytes.
type ManagerOutput struct {
	Output  *baserender.Output
	File    *dst.File
	Manager Manager
	Content []byte
}

// RenderFunc defines the function signature for rendering transformations,
// which takes a render context, a memory file opener, a list of transformations,
// and a content function for handling generated content. It returns an error if the rendering process fails.
type RenderFunc func(
	state *render.Context,
	opener gen.MemoryFileOpener,
	transformations []Transformation,
	contentFunc func(string),
) (err error)

// Manager defines the interface for managing the rendering of transformations,
type Manager interface {
	Render(ctx *contract.ShapingContext, pkgs []*model.Package, transformations []Transformation) ([]*baserender.Output, error)
}

// BasicTransformer provides a base implementation of the Transformer interface,
// handling common annotation processing and output path generation logic for shape and derive transformers.
type BasicTransformer struct {
	Position       model.Position
	Package        *model.Package
	Name           string
	AllowedOptions []string
	Options        model.Annotation
	Annotations    model.Annotations

	// Params holds the resolved plumber:param values (nested by dotted name) of the
	// comment group the transformer was declared in.
	Params map[string]any

	// OutputBase, when set, replaces the directory of Position as the base a
	// relative plumber:output is resolved against (plumber:context relative_to).
	OutputBase string
	// SourcePackagePath is the import path of the package holding the annotations,
	// set together with OutputBase.
	SourcePackagePath string

	// ContextPackage is the package targeted by a package-only plumber:context.
	ContextPackage *model.Package

	// ContextTypes are the types selected by the matcher of a collective plumber:context.
	ContextTypes []*model.Type
	// Collective is set for transformations of a collective plumber:context.
	Collective bool

	// outputDefaulted is set when Validate had to add the default plumber:output
	// because none was provided (annotation, macro or config).
	outputDefaulted bool
}

// SetOutputBase sets the directory a relative plumber:output is resolved against and
// the import path of the package holding the annotations.
func (t *BasicTransformer) SetOutputBase(dir, sourcePackagePath string) {
	t.OutputBase = dir
	t.SourcePackagePath = sourcePackagePath
}

// GetSourcePackagePath returns the import path of the package holding the annotations
// when an output base override is active, otherwise "".
func (t *BasicTransformer) GetSourcePackagePath() string {
	return t.SourcePackagePath
}

// SetContextPackage sets the package targeted by a package-only plumber:context.
func (t *BasicTransformer) SetContextPackage(pkg *model.Package) {
	t.ContextPackage = pkg
}

// GetContextPackage returns the package targeted by a package-only plumber:context, or nil.
func (t *BasicTransformer) GetContextPackage() *model.Package {
	return t.ContextPackage
}

// SetContextTypes marks the transformer collective and sets the matched types.
func (t *BasicTransformer) SetContextTypes(types []*model.Type) {
	t.ContextTypes = types
	t.Collective = true
}

// GetContextTypes returns the types matched by a collective plumber:context (never nil).
func (t *BasicTransformer) GetContextTypes() []*model.Type {
	if t.ContextTypes == nil {
		return []*model.Type{}
	}
	return t.ContextTypes
}

// IsCollective reports whether the transformer belongs to a collective plumber:context.
func (t *BasicTransformer) IsCollective() bool {
	return t.Collective
}

// SetParams sets the plumber:param values of the transformer.
func (t *BasicTransformer) SetParams(params map[string]any) {
	t.Params = params
}

// GetParams returns the plumber:param values of the transformer (never nil).
func (t *BasicTransformer) GetParams() map[string]any {
	if t.Params == nil {
		return map[string]any{}
	}
	return t.Params
}

func (t *BasicTransformer) GetName() string {
	return t.Name
}

func (t *BasicTransformer) GetPosition() model.Position {
	return t.Position
}

func (t *BasicTransformer) GetPackage() *model.Package {
	return t.Package
}

func (t *BasicTransformer) GetOptions() model.Annotation {
	return t.Options
}

// Validate checks if the transformer has the required annotations and options,
// and adds default annotations if necessary.
func (t *BasicTransformer) Validate(packager contract.Packager) error {
	if t.Annotations.Find(contract.OptionName) == nil {
		if len(t.Options.Args) > 0 {
			t.Annotations.Append(model.NewAnnotation(
				contract.OptionName,
				t.Options.Args,
				model.WithNamedArgs(t.Options.NamedArgs),
				model.WithOptionalImpliedBy(t.Options.ImpliedBy),
			))
		}
	}

	if t.Annotations.Find(contract.OptionOutput) == nil {
		t.outputDefaulted = true
		t.Annotations.Append(model.NewAnnotation(
			contract.OptionOutput,
			[]string{"generated.go"},
		))
	}

	return nil
}

func (t *BasicTransformer) GetAnnotations() model.Annotations {
	return t.Annotations
}

func (t *BasicTransformer) Mode() string {
	return t.Annotations.Find(contract.OptionMode).ValueOr(defaultValues[contract.OptionMode])
}

// Output generates the output filename for the transformed code based on the transformer configuration and the
// position of the annotated node.
//
// The returned filename is used as the final destination for the generated/derived code.
// In inplace mode this is the file the synthesized declarations are merged or appended into;
// the intermediate fragment used during template rendering is independent of this value.
func (t *BasicTransformer) Output() string {
	return t.Annotations.Find(contract.OptionOutput).Value()
}

// OutputExplicit reports whether plumber:output was provided explicitly (directly,
// through a macro or configuration) rather than defaulted by Validate. In inplace
// mode an explicit output is preferred over the receiver type's file when adding new
// methods.
func (t *BasicTransformer) OutputExplicit() bool {
	return !t.outputDefaulted && t.Annotations.Find(contract.OptionOutput) != nil
}

func (t *BasicTransformer) Accepts(annotation string) bool {
	return lo.Contains(t.AllowedOptions, annotation)
}

func (t *BasicTransformer) Add(annotation model.Annotation) {
	t.Annotations = append(t.Annotations, annotation)
}

func (t *BasicTransformer) Expand(
	ctx *contract.ShapingContext,
	pkgs []*model.Package,
	node model.Node,
	scope baserender.Scope,
	singularNames map[string]bool,
) error {
	dir := path.Dir(t.Position.Filename)
	if dir == "" || dir == "." {
		dir = node.GetPackage().Dir
	}
	if t.OutputBase != "" {
		// plumber:context relative_to: outputs are resolved against the requested
		// directory instead of the annotation's one.
		dir = path.Clean(t.OutputBase)
	}

	// Expose the group params as .Params to the annotation value templates.
	scope = maps.Clone(scope)
	if scope == nil {
		scope = baserender.Scope{}
	}
	scope["Params"] = t.GetParams()

	annotations, err := expand.TransformerAnnotations(ctx.StructurePathResolver, node, dir, t.Annotations, scope, singularNames)
	if err != nil {
		return err
	}
	t.Annotations = annotations

	// Path
	if output := t.Annotations.Find(contract.OptionOutput); output != nil {
		value := output.Value()
		if !strings.HasPrefix(value, "/") {
			value = strings.TrimPrefix(value, "./")
			value = path.Join(dir, value)
			output.SetValue(path.Clean(value))
		}
	}

	dir = path.Dir(t.Output())

	pkgPath, err := ctx.DeriveModulePath(dir)
	if err != nil {
		return fmt.Errorf("can't determinate package path based on dir: %q: %w", dir, err)
	}

	pkg, found := lo.Find(pkgs, func(p *model.Package) bool {
		return p.Path == pkgPath
	})
	if !found {
		return fmt.Errorf("can't find output package based on path: %s, derived package path: %s", dir, pkgPath)
	}
	t.Package = pkg

	return nil
}
