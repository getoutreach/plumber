// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file implements the fqn_exists template function, which reports whether a type
// given by its FQN (optionally masked into a different type name) is declared in the inspected packages.

package render

import (
	"fmt"

	"github.com/getoutreach/plumber/internal/astx"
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
		if len(mask) > 1 {
			return false, fmt.Errorf("fqn_exists: expected at most one mask, got %d", len(mask))
		}
		if fqn == "" {
			return false, fmt.Errorf("fqn_exists: FQN is required")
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
			return false, fmt.Errorf("fqn_exists: failed to resolve path of %q: %w", fqn, resolveErr)
		}
		if err != nil {
			return false, fmt.Errorf("fqn_exists: failed to parse FQN %q: %w", fqn, err)
		}

		if len(mask) == 1 && mask[0] != "" {
			parsed = parsed.Mask(mask[0])
		}
		fmt.Println("!!!!!", parsed)
		return context.GetPackages().TypeByFQN(parsed) != nil, nil
	}
}
