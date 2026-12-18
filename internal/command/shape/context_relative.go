// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file resolves the relative_to named argument of plumber:context, which
// changes the directory a relative plumber:output is resolved against from the file holding
// the annotations to a structure path or to the directory declaring a given type.

package shape

import (
	"fmt"
	"path"
	"strings"

	"github.com/getoutreach/plumber/internal/astx"
	"github.com/getoutreach/plumber/internal/command/shape/contract"
	"github.com/getoutreach/plumber/internal/command/shape/structure"
	"github.com/getoutreach/plumber/query/model"
)

// contextRelativeToArg is the plumber:context named argument selecting the base directory
// for relative plumber:output values.
const contextRelativeToArg = "relative_to"

// contextRelativeToContext is the relative_to keyword selecting the directory of the file
// declaring the context type itself (each matched type in matcher mode).
const contextRelativeToContext = "context"

// resolveContextRelativeTo resolves the relative_to named argument of a plumber:context
// annotation into an absolute directory. It returns "" when the argument is absent.
//
// Accepted forms:
//   - context — the directory of the file declaring the context type (target); in
//     matcher mode the caller resolves it per matched type.
//   - structure:<name>[/extra] — the resolved structure path directory; it does not need
//     to contain any type yet.
//   - a type FQN ("pkg/path".Type, "./rel".Type, "structure:<name>".Type) — the directory
//     of the file declaring the type. Relative package paths are resolved against the
//     package holding the annotation (pkg), like the context FQN itself.
func resolveContextRelativeTo(
	ctx *contract.ShapingContext, pkgs model.Packages, pkg *model.Package, m model.Annotation, target model.Node,
) (string, error) {
	value := strings.TrimSpace(m.NamedArgs[contextRelativeToArg])
	if value == "" {
		return "", nil
	}

	if value == contextRelativeToContext {
		if target == nil {
			return "", fmt.Errorf("%s=%s requires a resolved context type or package", contextRelativeToArg, value)
		}
		return nodeDir(target, value)
	}

	if strings.HasPrefix(value, structure.StructurePathPrefix) {
		dir, err := ctx.StructurePathResolver.ResolveStructurePath(value)
		if err != nil {
			return "", fmt.Errorf("failed to resolve %s=%q: %w", contextRelativeToArg, value, err)
		}
		if dir == "" || strings.HasPrefix(dir, structure.StructurePathPrefix) {
			return "", fmt.Errorf("failed to resolve %s=%q: no structure definitions configured", contextRelativeToArg, value)
		}
		return path.Clean(dir), nil
	}

	var resolveErr error
	fqn, err := astx.ParseRelativeFQN(pkg.Package.PkgPath, value, func(pkgPath, _ string) (string, bool) {
		resolvedPath, err := ctx.StructurePathResolver.ResolvePackagePath(pkgPath)
		if err != nil {
			resolveErr = err
			return "", false
		}
		return resolvedPath, resolvedPath != pkgPath
	})
	if resolveErr != nil {
		return "", fmt.Errorf("failed to resolve package path for %s=%q: %w", contextRelativeToArg, value, resolveErr)
	}
	if err != nil {
		return "", fmt.Errorf("invalid %s=%q: expected structure:<name> or a type FQN: %w", contextRelativeToArg, value, err)
	}
	t := pkgs.TypeByFQN(fqn)
	if t == nil {
		return "", fmt.Errorf("%w: %s type %s not found in packages", errContextUnresolved, contextRelativeToArg, fqn)
	}
	return nodeDir(t, fqn.String())
}

// nodeDir returns the directory of the file declaring node; label names it in errors.
func nodeDir(node model.Node, label string) (string, error) {
	filename := node.GetPosition().Filename
	if filename == "" {
		return "", fmt.Errorf("%s %s has no source position", contextRelativeToArg, label)
	}
	return path.Dir(filename), nil
}

// outputBaseFunc returns the relative_to output base for a resolved context type, or ""
// when relative_to is absent.
type outputBaseFunc func(target model.Node) (string, error)

// contextOutputBase validates the relative_to argument of m and returns a function
// resolving the output base per context type. Values that do not depend on the context
// type (structure paths, FQNs) are resolved once, up front, so errors surface even when
// a matcher selects no type.
func contextOutputBase(
	ctx *contract.ShapingContext, pkgs model.Packages, pkg *model.Package, m model.Annotation,
) (outputBaseFunc, error) {
	if strings.TrimSpace(m.NamedArgs[contextRelativeToArg]) == contextRelativeToContext {
		return func(target model.Node) (string, error) {
			return resolveContextRelativeTo(ctx, pkgs, pkg, m, target)
		}, nil
	}
	dir, err := resolveContextRelativeTo(ctx, pkgs, pkg, m, nil)
	if err != nil {
		return nil, err
	}
	return func(model.Node) (string, error) { return dir, nil }, nil
}

// packageDirNode returns a stand-in node located in the directory of pkg, so that
// relative_to=context resolves to the directory of a package-only context, which is a
// single folder just like the file of a context type. It fails when the directory of the
// package is unknown.
func packageDirNode(pkg *model.Package) (model.Node, error) {
	dir := pkg.EnsureDir()
	if dir == "" {
		return nil, fmt.Errorf("%s=%s: package %s has no directory", contextRelativeToArg, contextRelativeToContext, pkg.Path)
	}
	return &model.CommentGroup{Position: model.Position{Filename: path.Join(dir, pkg.Name+".go")}, Package: pkg}, nil
}

// applyOutputBase resolves the output base for target and sets it on every transformer.
// pkg is the package holding the annotations.
func applyOutputBase(ts []Transformer, outputBase outputBaseFunc, target model.Node, pkg *model.Package) error {
	if outputBase == nil {
		return nil
	}
	dir, err := outputBase(target)
	if err != nil || dir == "" {
		return err
	}
	for _, tr := range ts {
		tr.SetOutputBase(dir, pkg.Path)
	}
	return nil
}
