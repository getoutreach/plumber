// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file implements the fqn_exists and type_by_fqn template functions, which report whether a
// type given by its FQN (optionally masked into a different type name) is declared in the inspected packages
// and return it.

package render

import (
	"fmt"

	"github.com/getoutreach/plumber/internal/astx"
	"github.com/getoutreach/plumber/query/model"
)

// fqnExists returns a template function reporting whether the type with the given FQN
// is declared in the inspected packages of the context.
//
// The FQN is parsed like any FQN in annotations: relative package paths ("./", "../")
// resolve against the package being rendered and structure paths through the context
// path resolver. The optional second argument is a mask (see astx.FQN.Mask, e.g.
// "%s_Filter") applied to the type name before the lookup, so the existence of a type
// derived from the given one can be checked. An empty mask is ignored.
//
// Only declared types match: the lookup is an exact comparison of the (masked) FQN
// with the FQN of the types of the inspected packages, so pointers, slices and
// instantiated generics do not match. Without inspected packages the result is false.
func fqnExists(context Context) func(fqn string, mask ...string) (bool, error) {
	return func(fqn string, mask ...string) (bool, error) {
		parsed, err := parseContextFQN(context, "fqn_exists", fqn, mask)
		if err != nil {
			return false, err
		}
		return context.GetPackages().TypeByFQN(parsed) != nil, nil
	}
}

// typeByFQN returns a template function resolving the *model.Type declared with the given
// FQN in the inspected packages, or nil when there is none, so it is safe to use with
// `with`/`if`. The FQN and the optional mask are handled exactly like in fqn_exists; only
// declared types match.
func typeByFQN(context Context) func(fqn string, mask ...string) (*model.Type, error) {
	return func(fqn string, mask ...string) (*model.Type, error) {
		parsed, err := parseContextFQN(context, "type_by_fqn", fqn, mask)
		if err != nil {
			return nil, err
		}
		return context.GetPackages().TypeByFQN(parsed), nil
	}
}

// parseContextFQN parses the FQN argument of the FQN template functions: relative package
// paths resolve against the package being rendered, structure paths through the context
// path resolver, and the optional mask is applied to the type name. name prefixes errors.
func parseContextFQN(context Context, name, fqn string, mask []string) (*astx.FQN, error) {
	if len(mask) > 1 {
		return nil, fmt.Errorf("%s: expected at most one mask, got %d", name, len(mask))
	}
	if fqn == "" {
		return nil, fmt.Errorf("%s: FQN is required", name)
	}

	var resolveErr error
	parsed, err := astx.ParseRelativeFQN(context.GetPkgPath(), fqn, func(pkgPath, _ string) (string, bool) {
		resolve := context.GetPathResolver()
		if resolve == nil {
			return "", false
		}
		resolved, err := resolve(pkgPath)
		if err != nil {
			resolveErr = err
			return "", false
		}
		return resolved, resolved != pkgPath
	})
	if resolveErr != nil {
		return nil, fmt.Errorf("%s: failed to resolve path of %q: %w", name, fqn, resolveErr)
	}
	if err != nil {
		return nil, fmt.Errorf("%s: failed to parse FQN %q: %w", name, fqn, err)
	}

	if len(mask) == 1 && mask[0] != "" {
		parsed = parsed.Mask(mask[0])
	}
	return parsed, nil
}
