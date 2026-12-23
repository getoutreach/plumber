// Copyright 2024 Outreach Corporation. All Rights Reserved.

// Description: Render context for managing rendering options and modules.
package render

import (
	"github.com/getoutreach/plumber/internal/command/shape/render/view"
	"github.com/getoutreach/plumber/internal/genius/gen"
	"github.com/getoutreach/plumber/query/model"
)

// Context interface
type (
	// PathResolverFunc is a function that resolves a path (e.g. structure:-prefixed)
	// to an actual Go import path. It returns the resolved path and an error if
	// resolution fails. When the path does not need resolving the input is returned unchanged.
	PathResolverFunc = func(string) (string, error)

	// RenderContext is the main context struct used during rendering, containing all necessary information
	// and options for the rendering process.
	//nolint: revive //Why: There is already Context Interface defined
	RenderContext struct {
		RenderOptions   []gen.RenderOptionsFunc
		Modules         *ModuleRegister
		PkgPath         string
		Package         *model.Package
		Output          string
		Templates       []string
		DataFactoryFunc func(scope Scope) any
		PathResolver    PathResolverFunc
		// Packages holds the inspected packages, used to look up declared types by FQN
		// (fqn_exists template function). It is nil when no package was inspected.
		Packages model.Packages
	}

	// Context defines the interface for accessing rendering context information and options.
	Context interface {
		GetRenderOptions() []gen.RenderOptionsFunc
		GetModules() *ModuleRegister
		GetPkgPath() string
		GetPackage() *model.Package
		GetOutput() string
		GetTemplates() []string
		ContextRenderOptions() []gen.RenderOptionsFunc
		WithPriorityRenderOptions(opts ...gen.RenderOptionsFunc)
		WithRenderOptions(opts ...gen.RenderOptionsFunc)
		WithDataFactoryFunc(f func(scope Scope) any)
		DataFactory(scope Scope) any
		GetPathResolver() PathResolverFunc
		GetPackages() model.Packages
		Context() ContextCloner
	}

	// ContextCloner extends Context with a Clone method for creating copies of the context.
	ContextCloner interface {
		Context
		Clone() ContextCloner
	}

	// Scope is a simple type alias for a map used to hold arbitrary key-value pairs during rendering
	Scope = map[any]any
)

func NewRenderContext(modules *ModuleRegister, pkg *model.Package, output string) *RenderContext {
	return &RenderContext{
		Modules: modules,
		Package: pkg,
		Output:  output,
		PkgPath: pkg.Path,
	}
}

func (c *RenderContext) GetRenderOptions() []gen.RenderOptionsFunc {
	return c.RenderOptions
}

func (c *RenderContext) WithPriorityRenderOptions(opts ...gen.RenderOptionsFunc) {
	c.RenderOptions = append(append([]gen.RenderOptionsFunc{}, opts...), c.RenderOptions...)
}

func (c *RenderContext) WithRenderOptions(opts ...gen.RenderOptionsFunc) {
	c.RenderOptions = append(c.RenderOptions, opts...)
}

func (c *RenderContext) GetModules() *ModuleRegister {
	return c.Modules
}

func (c *RenderContext) GetPkgPath() string {
	return c.PkgPath
}

func (c *RenderContext) GetPackage() *model.Package {
	return c.Package
}

func (c *RenderContext) GetOutput() string {
	return c.Output
}

func (c *RenderContext) GetTemplates() []string {
	return c.Templates
}

func (c *RenderContext) Context() ContextCloner {
	return c
}

func (c *RenderContext) DataFactory(scope Scope) any {
	if c.DataFactoryFunc != nil {
		return c.DataFactoryFunc(scope)
	}
	return view.Base{
		Scope: scope,
	}
}

func (c *RenderContext) WithDataFactoryFunc(f func(scope Scope) any) {
	c.DataFactoryFunc = f
}

func (c *RenderContext) GetPathResolver() PathResolverFunc {
	return c.PathResolver
}

func (c *RenderContext) GetPackages() model.Packages {
	return c.Packages
}

func (c *RenderContext) ContextRenderOptions() []gen.RenderOptionsFunc {
	opts := make([]gen.RenderOptionsFunc, 0, len(c.RenderOptions)+1)
	opts = append(opts, c.RenderOptions...)
	if c.Templates != nil {
		opts = append(opts, gen.WithFS(EmbededTemplates,
			c.Templates...,
		))
	}
	return opts
}

func (c *RenderContext) Clone() ContextCloner {
	return &RenderContext{
		RenderOptions:   append([]gen.RenderOptionsFunc{}, c.RenderOptions...),
		Modules:         c.Modules,
		PkgPath:         c.PkgPath,
		Package:         c.Package,
		Output:          c.Output,
		Templates:       append([]string{}, c.Templates...),
		DataFactoryFunc: c.DataFactoryFunc,
		PathResolver:    c.PathResolver,
		Packages:        c.Packages,
	}
}
