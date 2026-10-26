// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file implements the type_resolve template function, which looks up the
// model.Type declared for a model.TypeSpec (e.g. the type of a struct field) in the inspected packages.

package render

import (
	"go/types"

	"github.com/getoutreach/plumber/internal/astx"
	"github.com/getoutreach/plumber/query/model"
)

// typeResolve returns a template function resolving the *model.Type declared for a
// spec among the given packages. The lookup order is:
//
//  1. Exact match of spec.FQN against declared types (e.g. `"pkg".Foo`).
//  2. When the spec carries go/types information: aliases and pointers are
//     stripped and, for named types, the generic origin is used, so `*Foo`,
//     `**Foo` and `Foo[int]` resolve to the declaration of `Foo`.
//
// Slices, maps, channels, basic types and types outside the inspected packages
// resolve to nil, so the function is safe to use with `with`/`if`.
func typeResolve(pkgs model.Packages) func(spec model.TypeSpec) *model.Type {
	return func(spec model.TypeSpec) *model.Type {
		if spec.FQN != "" {
			if t := typeByFQNString(pkgs, spec.FQN); t != nil {
				return t
			}
		}
		named := declaredNamed(spec.Type)
		if named == nil {
			return nil
		}
		return typeByFQNString(pkgs, astx.FQNFromGoType(named.Origin()).String())
	}
}

// declaredNamed strips aliases and pointers from t and returns the resulting named
// type, or nil when t is not (a pointer to) a named type.
func declaredNamed(t types.Type) *types.Named {
	for t != nil {
		t = types.Unalias(t)
		switch v := t.(type) {
		case *types.Pointer:
			t = v.Elem()
		case *types.Named:
			return v
		default:
			return nil
		}
	}
	return nil
}

// typeByFQNString returns the type declared with the given FQN, or nil.
func typeByFQNString(pkgs model.Packages, fqn string) *model.Type {
	for _, pkg := range pkgs {
		if pkg == nil {
			continue
		}
		for _, t := range pkg.Types {
			if t != nil && t.Spec.FQN == fqn {
				return t
			}
		}
	}
	return nil
}
