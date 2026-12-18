// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file defines the Transformer for Derive command

package shape

import (
	"github.com/getoutreach/plumber/internal/command/shape/contract"
	"github.com/getoutreach/plumber/internal/command/shape/render"
	"github.com/getoutreach/plumber/internal/genius/gen"
	baserender "github.com/getoutreach/plumber/internal/render"
	"github.com/getoutreach/plumber/query/model"
)

// RenderTransformer is a concrete implementation of the Transformer interface that renders
// the "plumber/command/render" template of its plumber:template templates. It has no built-in
// template and no restriction on the type kind; the type is optional (a package context or
// no type at all is valid).
type RenderTransformer struct {
	BasicTransformer
}

// NewRenderTransformer creates a new RenderTransformer with the given position and annotation.
func NewRenderTransformer(n contract.Node, a model.Annotation) *RenderTransformer {
	return &RenderTransformer{
		BasicTransformer: BasicTransformer{
			Position:       n.GetPosition(),
			Name:           "render",
			AllowedOptions: defaultOptions,
			Options:        a,
		},
	}
}

// Render renders the transformation. tp is nil when the transformation has no context type.
func (t *RenderTransformer) Render(
	context *render.Context, tp *model.Type, scope baserender.Scope, output string, opener gen.MemoryFileOpener,
) (string, error) {
	return render.Render(context, tp, scope, output, opener)
}
