// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file implements the Render renderer which renders user templates for an optional subject type.

package render

import (
	"github.com/getoutreach/plumber/internal/command/shape/render/view"
	"github.com/getoutreach/plumber/internal/genius/gen"
	"github.com/getoutreach/plumber/internal/render"
	"github.com/getoutreach/plumber/query/model"
)

// RenderEntryTemplate is the name of the template a plumber:render template must define.
// It is the only entry point: plumber:render has no built-in template.
const RenderEntryTemplate = "plumber/command/render"

// Render renders the "plumber/command/render" template defined by the transformation's
// plumber:template templates. Unlike Shape and Derive it accepts any type kind and also
// works without a type: tp is nil when the transformation targets a package
// (plumber:context <package>) instead of a type, in which case templates have to rely on
// .Scope (Params, Custom, Context) only.
func Render(context *Context, tp *model.Type, scope render.Scope, output string, opener gen.MemoryFileOpener) (string, error) {
	context = context.Clone()
	context.WithPriorityRenderOptions(
		gen.WithFuncMap(gen.BaseFuncMap),
		withRenderFuncMap(context, output),
	)
	context.WithDataFactoryFunc(func(scope render.Scope) any {
		return &view.Struct{
			Type: tp,
			Base: view.Base{
				Scope: scope,
			},
		}
	})
	return contentError(
		render.Render(context, RenderEntryTemplate, scope, output, opener),
	)
}
