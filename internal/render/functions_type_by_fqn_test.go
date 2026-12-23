// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file tests the type_by_fqn template function.

package render

import (
	"errors"
	"strings"
	"testing"
	"text/template"

	"gotest.tools/v3/assert"
)

func TestTypeByFQN(t *testing.T) {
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
		want    string // expected type name, "" for nil
		wantErr string
	}{
		{name: "exists", fqn: `"example.com/app/svc".User`, want: "User"},
		{name: "missing", fqn: `"example.com/app/svc".Missing`},
		{name: "masked", fqn: `"example.com/app/svc".User`, mask: []string{"%s_Filter"}, want: "User_Filter"},
		{name: "masked missing", fqn: `"example.com/app/svc".User`, mask: []string{"%s_Sort"}},
		{name: "empty mask ignored", fqn: `"example.com/app/svc".User`, mask: []string{""}, want: "User"},
		{name: "relative", fqn: `"./".User`, want: "User"},
		{name: "relative sibling", fqn: `"../other".Order`, want: "Order"},
		{name: "structure path", fqn: `"structure:other".Order`, want: "Order"},
		{name: "pointer is not declared type", fqn: `*"example.com/app/svc".User`},
		{name: "too many masks", fqn: `"example.com/app/svc".User`, mask: []string{"a", "b"}, wantErr: "type_by_fqn: expected at most one mask"},
		{name: "empty fqn", fqn: "", wantErr: "type_by_fqn: FQN is required"},
		{name: "invalid fqn", fqn: `"unterminated`, wantErr: "failed to parse FQN"},
		{name: "resolver error", fqn: `"structure:broken".User`, wantErr: "failed to resolve path"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := typeByFQN(fqnExistsContext(resolver))(tt.fqn, tt.mask...)
			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)
				return
			}
			assert.NilError(t, err)
			if tt.want == "" {
				assert.Assert(t, got == nil)
				return
			}
			assert.Assert(t, got != nil)
			assert.Equal(t, got.Name, tt.want)
		})
	}
}

func TestTypeByFQN_NoPackages(t *testing.T) {
	got, err := typeByFQN(fqnExistsContext(nil))(`"example.com/app/other".Nope`)
	assert.NilError(t, err)
	assert.Assert(t, got == nil)
}

// TestTypeByFQN_Registered verifies the function is described and callable from a template.
func TestTypeByFQN_Registered(t *testing.T) {
	desc, build := FunctionsDescription()
	found := false
	for _, d := range desc.Descriptions() {
		if d.Name == "type_by_fqn" {
			found = true
			assert.Assert(t, d.Description != "")
			assert.Assert(t, d.Usage != "")
		}
	}
	assert.Assert(t, found, "type_by_fqn is not described")

	fm, dispose := build(fqnExistsContext(nil), nil, "out.go")
	defer dispose()
	user := "`\"./\".User`"
	tpl := template.Must(template.New("t").Funcs(fm).Parse(
		"{{ with type_by_fqn " + user + " }}{{ .Name }}{{ end }}|{{ with type_by_fqn " + user + ` "%s_Filter" }}{{ .Name }}{{ end }}|` +
			"{{ with type_by_fqn " + user + ` "%s_Sort" }}{{ .Name }}{{ else }}none{{ end }}`))
	var sb strings.Builder
	assert.NilError(t, tpl.Execute(&sb, nil))
	assert.Equal(t, sb.String(), "User|User_Filter|none")
}

// TestTypeByFQN_FromModule verifies that an FQN built from a package path and a type name
// with module(...).FQN resolves with type_by_fqn, including relative and structure paths.
func TestTypeByFQN_FromModule(t *testing.T) {
	resolver := func(p string) (string, error) {
		if p == "structure:other" {
			return "example.com/app/other", nil
		}
		return p, nil
	}
	_, build := FunctionsDescription()
	fm, dispose := build(fqnExistsContext(resolver), nil, "out.go")
	defer dispose()
	tpl := template.Must(template.New("t").Funcs(fm).Parse(
		`{{ with type_by_fqn ((module "structure:other").FQN "Order") }}{{ .Name }}{{ end }}|` +
			`{{ with type_by_fqn ((module "example.com/app/svc").FQN "User") "%s_Filter" }}{{ .Name }}{{ end }}|` +
			`{{ (module "./").FQN "User" }}`))
	var sb strings.Builder
	assert.NilError(t, tpl.Execute(&sb, nil))
	assert.Equal(t, sb.String(), `Order|User_Filter|"example.com/app/svc".User`)
}

func TestFQNOf(t *testing.T) {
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
		name, pkg, typeName, want, wantErr string
	}{
		{name: "absolute", pkg: "example.com/app/svc", typeName: "User", want: `"example.com/app/svc".User`},
		{name: "relative", pkg: "./", typeName: "User", want: `"example.com/app/svc".User`},
		{name: "relative sibling", pkg: "../other", typeName: "Order", want: `"example.com/app/other".Order`},
		{name: "structure", pkg: "structure:other", typeName: "Order", want: `"example.com/app/other".Order`},
		{name: "pointer expression", pkg: "example.com/app/svc", typeName: "*User", want: `*"example.com/app/svc".User`},
		{name: "builtin stays unqualified", pkg: "example.com/app/svc", typeName: "string", want: "string"},
		{name: "empty package", pkg: "", typeName: "User", wantErr: "module path is required"},
		{name: "empty type", pkg: "./", typeName: "", wantErr: "type name is required"},
		{name: "resolver error", pkg: "structure:broken", typeName: "User", wantErr: "failed to resolve path"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := fqnOf(fqnExistsContext(resolver))(tt.pkg, tt.typeName)
			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)
				return
			}
			assert.NilError(t, err)
			assert.Equal(t, got, tt.want)
		})
	}
}

// TestFQNOf_Registered verifies fqn is described, callable and feeds type_by_fqn.
func TestFQNOf_Registered(t *testing.T) {
	desc, build := FunctionsDescription()
	found := false
	for _, d := range desc.Descriptions() {
		if d.Name == "fqn" {
			found = true
			assert.Assert(t, d.Description != "")
			assert.Assert(t, d.Usage != "")
		}
	}
	assert.Assert(t, found, "fqn is not described")

	fm, dispose := build(fqnExistsContext(nil), nil, "out.go")
	defer dispose()
	tpl := template.Must(template.New("t").Funcs(fm).Parse(
		`{{ with type_by_fqn (fqn "./" "User") "%s_Filter" }}{{ .Name }}{{ end }}|{{ fqn "./" "User" }}`))
	var sb strings.Builder
	assert.NilError(t, tpl.Execute(&sb, nil))
	assert.Equal(t, sb.String(), `User_Filter|"example.com/app/svc".User`)
}
