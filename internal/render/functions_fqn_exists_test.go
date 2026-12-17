// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file tests the fqn_exists template function.

package render

import (
	"errors"
	"strings"
	"testing"
	"text/template"

	"github.com/getoutreach/plumber/query/model"
	"gotest.tools/v3/assert"
)

func fqnExistsContext(resolver PathResolverFunc) *RenderContext {
	pkg := &model.Package{
		Path: "example.com/app/svc",
		Types: []*model.Type{
			{Name: "User", Spec: model.TypeSpec{FQN: `"example.com/app/svc".User`}},
			{Name: "User_Filter", Spec: model.TypeSpec{FQN: `"example.com/app/svc".User_Filter`}},
			{Name: "Order", Spec: model.TypeSpec{FQN: `"example.com/app/other".Order`}},
		},
	}
	c := NewRenderContext(NewModuleRegister(), pkg, "out.go")
	c.Packages = model.Packages{pkg}
	c.PathResolver = resolver
	return c
}

func TestFQNExists(t *testing.T) {
	resolver := func(p string) (string, error) {
		switch p {
		case "structure:other":
			return "example.com/app/other", nil
		case "structure:broken":
			return "", errors.New("boom")
		}
		return p, nil
	}
	tests := []struct {
		name    string
		fqn     string
		mask    []string
		want    bool
		wantErr string
	}{
		{name: "exists", fqn: `"example.com/app/svc".User`, want: true},
		{name: "missing", fqn: `"example.com/app/svc".Missing`},
		{name: "other package", fqn: `"example.com/app/other".User`},
		{name: "masked exists", fqn: `"example.com/app/svc".User`, mask: []string{"%s_Filter"}, want: true},
		{name: "masked missing", fqn: `"example.com/app/svc".User`, mask: []string{"%s_Sort"}},
		{name: "masked from missing", fqn: `"example.com/app/svc".Nope`, mask: []string{"%s_Filter"}},
		{name: "empty mask ignored", fqn: `"example.com/app/svc".User`, mask: []string{""}, want: true},
		{name: "relative", fqn: `"./".User`, want: true},
		{name: "relative sibling", fqn: `"../other".Order`, want: true},
		{name: "structure path", fqn: `"structure:other".Order`, want: true},
		{name: "pointer is not declared type", fqn: `*"example.com/app/svc".User`},
		{name: "too many masks", fqn: `"example.com/app/svc".User`, mask: []string{"a", "b"}, wantErr: "at most one mask"},
		{name: "empty fqn", fqn: "", wantErr: "FQN is required"},
		{name: "invalid fqn", fqn: `"unterminated`, wantErr: "failed to parse FQN"},
		{name: "resolver error", fqn: `"structure:broken".User`, wantErr: "failed to resolve path"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := fqnExists(fqnExistsContext(resolver))(tt.fqn, tt.mask...)
			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)
				return
			}
			assert.NilError(t, err)
			assert.Equal(t, got, tt.want)
		})
	}
}

func TestFQNExists_NoPackages(t *testing.T) {
	c := NewRenderContext(NewModuleRegister(), &model.Package{Path: "example.com/app/svc"}, "out.go")
	got, err := fqnExists(c)(`"example.com/app/svc".User`)
	assert.NilError(t, err)
	assert.Equal(t, got, false)
}

// TestFQNExists_Registered verifies the function is described and callable from a template.
func TestFQNExists_Registered(t *testing.T) {
	desc, build := FunctionsDescription()
	found := false
	for _, d := range desc.Descriptions() {
		if d.Name == "fqn_exists" {
			found = true
			assert.Assert(t, d.Description != "")
			assert.Assert(t, d.Usage != "")
		}
	}
	assert.Assert(t, found, "fqn_exists is not described")

	fm, dispose := build(fqnExistsContext(nil), nil, "out.go")
	defer dispose()
	user := "`\"./\".User`"
	tpl := template.Must(template.New("t").Funcs(fm).Parse(
		"{{ fqn_exists " + user + " }}|{{ fqn_exists " + user + ` "%s_Filter" }}|{{ fqn_exists ` + user + ` "%s_Sort" }}`))
	var sb strings.Builder
	assert.NilError(t, tpl.Execute(&sb, nil))
	assert.Equal(t, sb.String(), "true|true|false")
}
