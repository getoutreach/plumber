// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: Tests for optional plumber:scope resolution.

package shape

import (
	"context"
	"testing"

	"github.com/getoutreach/plumber/internal/command/shape/contract"
	"github.com/getoutreach/plumber/internal/command/shape/structure"
	baserender "github.com/getoutreach/plumber/internal/render"
	"github.com/getoutreach/plumber/query/model"
	"gotest.tools/v3/assert"
)

// scopeTransformer creates a transformer in package example.com/app with the given scope annotations.
func scopeTransformer(namedArgs ...map[string]string) *Shaper {
	pkg := &model.Package{Path: "example.com/app"}
	tr := &Shaper{BasicTransformer: BasicTransformer{Name: "shape", Package: pkg}}
	for _, na := range namedArgs {
		tr.Annotations = append(tr.Annotations,
			model.NewAnnotation(contract.OptionScope, []string{"Row"}, model.WithNamedArgs(na)))
	}
	return tr
}

func TestInflateCustomScopeOptional(t *testing.T) {
	row := &model.Type{Name: "Row", Spec: model.TypeSpec{FQN: `"example.com/app".Row`}}
	pkgs := []*model.Package{{Path: "example.com/app", Types: []*model.Type{row}}}
	ctx := contract.NewShapingContext(context.Background(), nil, nil, &structure.NoopResolver{})

	tests := []struct {
		name      string
		namedArgs map[string]string
		expected  any
		err       string
	}{
		{name: "resolved", namedArgs: map[string]string{"type": `"./".Row`, "optional": "true"}, expected: row},
		{name: "optional empty type", namedArgs: map[string]string{"type": "", "optional": "true"}, expected: nil},
		{name: "optional not found", namedArgs: map[string]string{"type": `"./".Missing`, "optional": "true"}, expected: nil},
		{name: "required empty type", namedArgs: map[string]string{"type": ""}, err: "failed to resolve FQN"},
		{name: "required not found", namedArgs: map[string]string{"type": `"./".Missing`}, err: "not found in packages"},
		{name: "optional=false", namedArgs: map[string]string{"type": `"./".Missing`, "optional": "false"}, err: "not found in packages"},
		{name: "invalid optional", namedArgs: map[string]string{"type": `"./".Row`, "optional": "maybe"}, err: `invalid optional="maybe"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scope := baserender.Scope{}
			err := inflateCustomScope(ctx, scopeTransformer(tt.namedArgs), pkgs, scope)
			if tt.err != "" {
				assert.ErrorContains(t, err, tt.err)
				return
			}
			assert.NilError(t, err)
			custom := scope["Custom"].(map[string]any)
			v, ok := custom["Row"]
			assert.Assert(t, ok, "optional scope key must be present")
			if tt.expected == nil {
				assert.Assert(t, v == nil)
			} else {
				assert.Equal(t, v, tt.expected)
			}
		})
	}
}
