// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file defines the render Context, Output, and ModuleRegister types used to
// coordinate Go type rendering from the plumber query model.

// Package render provides utilities for rendering Go type definitions from the plumber query model into generated source files.
package render

import (
	"embed"

	"github.com/getoutreach/plumber/internal/render"
	"github.com/getoutreach/plumber/query/model"
)

// Vars
var (
	// EmbededTemplates is an embedded filesystem containing the default templates for rendering Go code.
	//
	//go:embed templates/*
	EmbededTemplates embed.FS
)

// TypeWrapperProvider is an interface that provides a method for wrapping a model.TypeSpec
// with additional information or transformations during the rendering process.
// The subject parameter carries annotations of the entity being wrapped (e.g. a struct field)
// to support annotation-based match rules.
type TypeWrapperProvider interface {
	WrapType(name string, t *model.TypeSpec, subject model.AnnotationProvider) (*model.TypeSpec, error)
}

// Template represents a renderable template with a name and associated rendering logic.
type Template interface {
	Name() string
}

// Context represents the context for rendering a transformation, containing information about the package, modules, output path,
type Context struct {
	render.ContextCloner
	Ignores *Ignores
	Wrapper TypeWrapperProvider
	// Packages holds all inspected packages; used to resolve model types by their
	// spec (type_resolve template function).
	Packages model.Packages
}

func (c *Context) WithIgnores(ignores *Ignores) *Context {
	return &Context{
		ContextCloner: c.ContextCloner.Clone(),
		Ignores:       ignores,
		Wrapper:       c.Wrapper,
		Packages:      c.Packages,
	}
}

func (c *Context) Clone() *Context {
	return &Context{
		ContextCloner: c.ContextCloner.Clone(),
		Ignores:       c.Ignores,
		Wrapper:       c.Wrapper,
		Packages:      c.Packages,
	}
}

func contentError(o *render.Output, err error) (string, error) {
	if err != nil || o == nil {
		return "", err
	}
	return string(o.Content), err
}
