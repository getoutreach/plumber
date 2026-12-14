// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: Tests for resolving the relative_to named argument of plumber:context.

package shape

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/getoutreach/plumber/internal/command/shape/contract"
	"github.com/getoutreach/plumber/internal/command/shape/structure"
	"github.com/getoutreach/plumber/query/model"
)

// stubStructureResolver resolves structure:<name> to <dir>/<name> and fails for "missing".
type stubStructureResolver struct{ dir string }

func (r stubStructureResolver) ResolveStructurePath(p string) (string, error) {
	name, ok := strings.CutPrefix(p, structure.StructurePathPrefix)
	if !ok {
		return p, nil
	}
	if name == "missing" {
		return "", errors.New("structure path 'missing' not found")
	}
	return filepath.Join(r.dir, name), nil
}

func (r stubStructureResolver) ResolvePackagePath(p string) (string, error) { return p, nil }

func TestResolveContextRelativeTo(t *testing.T) {
	pkg, dir := inspectVarFixture(t, "context_relative_to", map[string]string{
		"worker.go": "package context_relative_to\n\ntype Worker struct{}\n",
	})
	pkgs := model.Packages{pkg}
	worker := pkg.Types[0]

	tests := []struct {
		name     string
		resolver contract.StructurePathResolver
		value    string
		target   model.Node
		want     string
		wantErr  string
	}{
		{name: "absent", resolver: &structure.NoopResolver{}, value: "", want: ""},
		{name: "relative fqn", resolver: &structure.NoopResolver{}, value: `"./".Worker`, want: dir},
		{name: "absolute fqn", resolver: &structure.NoopResolver{}, value: `"` + pkg.Path + `".Worker`, want: dir},
		{name: "structure", resolver: stubStructureResolver{dir: "/base"}, value: "structure:domain.entity", want: "/base/domain.entity"},
		{
			name: "structure with extra", resolver: stubStructureResolver{dir: "/base"},
			value: "structure:domain.entity/sub", want: "/base/domain.entity/sub",
		},
		{name: "unknown structure", resolver: stubStructureResolver{dir: "/base"}, value: "structure:missing", wantErr: "not found"},
		{
			name: "no structures configured", resolver: &structure.NoopResolver{},
			value: "structure:domain.entity", wantErr: "no structure definitions configured",
		},
		{name: "context", resolver: &structure.NoopResolver{}, value: "context", target: worker, want: dir},
		{name: "context without target", resolver: &structure.NoopResolver{}, value: "context", wantErr: "requires a resolved context type"},
		{name: "unknown type", resolver: &structure.NoopResolver{}, value: `"./".Missing`, wantErr: "not found in packages"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := &contract.ShapingContext{StructurePathResolver: tt.resolver}
			ann := model.NewAnnotation("plumber:context", []string{`"./".Worker`},
				model.WithNamedArgs(map[string]string{contextRelativeToArg: tt.value}))
			got, err := resolveContextRelativeTo(ctx, pkgs, pkg, ann, tt.target)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("expected error containing %q, got %v", tt.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestResolveFQN_UsesSourcePackageWithOutputBase(t *testing.T) {
	ctx := &contract.ShapingContext{StructurePathResolver: &structure.NoopResolver{}}
	tr := &Shaper{BasicTransformer: BasicTransformer{Package: &model.Package{Path: "example.com/out"}}}

	fqn, err := resolveFQN(ctx, tr, `"./".T`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(fqn.String(), "example.com/out") {
		t.Errorf("without output base expected output package, got %s", fqn)
	}

	tr.SetOutputBase("/somewhere", "example.com/src")
	fqn, err = resolveFQN(ctx, tr, `"./".T`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(fqn.String(), "example.com/src") {
		t.Errorf("with output base expected source package, got %s", fqn)
	}
}
