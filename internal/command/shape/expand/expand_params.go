// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file implements resolution of plumber:param annotations into typed macro
// parameters and the early ([[ ]]) template rendering of macro content.

package expand

import (
	"bytes"
	"fmt"
	"sort"
	"strings"
	"text/template"

	"github.com/Masterminds/sprig/v3"
	"github.com/getoutreach/plumber/internal/astx"
	"github.com/getoutreach/plumber/internal/command/shape/config"
	"github.com/getoutreach/plumber/internal/command/shape/contract"
	"github.com/getoutreach/plumber/internal/render"
	"github.com/getoutreach/plumber/query/model"
)

// Early template delimiters used for macro content. Content is rendered with these
// delimiters when the macro is expanded (before the target type is known), while
// {{ }} templates stay untouched and are expanded later against the target type.
const (
	earlyLeftDelim  = "[["
	earlyRightDelim = "]]"
)

// ResolveParams resolves the plumber:param annotations of a comment group into a nested
// map keyed by the dotted param name (leaves are *model.Type). The returned names list
// the provided params in declaration order. FQNs support relative ("./") and structure
// ("structure:...") package paths, resolved against pkg.
func ResolveParams(
	resolver contract.StructurePathResolver,
	pkgs model.Packages,
	pkg *model.Package,
	annotations model.Annotations,
) (params map[string]any, names []string, err error) {
	params = map[string]any{}
	for _, a := range annotations.FindAll(contract.OptionParam) {
		if len(a.Args) != 1 || strings.TrimSpace(a.Args[0]) == "" {
			return nil, nil, fmt.Errorf("%s requires exactly one name argument", contract.OptionParam)
		}
		name := a.Args[0]
		fqnStr, ok := a.NamedArgs["type"]
		if !ok || fqnStr == "" {
			return nil, nil, fmt.Errorf("%s %q requires a type=<FQN> named argument", contract.OptionParam, name)
		}
		t, err := resolveParamType(resolver, pkgs, pkg, fqnStr)
		if err != nil {
			return nil, nil, fmt.Errorf("%s %q: %w", contract.OptionParam, name, err)
		}
		if err := setNested(params, name, t); err != nil {
			return nil, nil, fmt.Errorf("%s %q: %w", contract.OptionParam, name, err)
		}
		names = append(names, name)
	}
	return params, names, nil
}

// resolveParamType resolves fqnStr to a type declared in pkgs.
func resolveParamType(
	resolver contract.StructurePathResolver, pkgs model.Packages, pkg *model.Package, fqnStr string,
) (*model.Type, error) {
	pkgPath := ""
	if pkg != nil {
		pkgPath = pkg.Path
	}
	var resolveErr error
	fqn, err := astx.ParseRelativeFQN(pkgPath, fqnStr, func(p, _ string) (string, bool) {
		if resolver == nil {
			return p, false
		}
		resolved, err := resolver.ResolvePackagePath(p)
		if err != nil {
			resolveErr = err
			return "", false
		}
		return resolved, resolved != p
	})
	if resolveErr != nil {
		return nil, fmt.Errorf("failed to resolve package path of %q: %w", fqnStr, resolveErr)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to parse FQN %q: %w", fqnStr, err)
	}
	t := pkgs.TypeByFQN(fqn)
	if t == nil {
		return nil, fmt.Errorf("type %s not found in inspected packages", fqn)
	}
	return t, nil
}

// setNested stores value under the dotted name in m, creating intermediate maps.
// It fails for duplicate names and for names colliding with an existing leaf/branch.
func setNested(m map[string]any, name string, value any) error {
	parts := strings.Split(name, ".")
	cur := m
	for i, p := range parts {
		if p == "" {
			return fmt.Errorf("invalid param name %q", name)
		}
		last := i == len(parts)-1
		existing, exists := cur[p]
		if last {
			if exists {
				if _, isMap := existing.(map[string]any); isMap {
					return fmt.Errorf("param %q collides with params nested under it", name)
				}
				return fmt.Errorf("duplicate param %q", name)
			}
			cur[p] = value
			return nil
		}
		if !exists {
			next := map[string]any{}
			cur[p] = next
			cur = next
			continue
		}
		next, ok := existing.(map[string]any)
		if !ok {
			return fmt.Errorf("param %q collides with param %q", name, strings.Join(parts[:i+1], "."))
		}
		cur = next
	}
	return nil
}

// validateMacroParams checks the provided params against the macro declaration:
// every required param must be provided.
func validateMacroParams(macro *config.PlumberMacroConfig, provided []string) error {
	have := make(map[string]bool, len(provided))
	for _, p := range provided {
		have[p] = true
	}
	var missing []string
	for _, p := range macro.Params {
		if p.Required && !have[p.Name] {
			missing = append(missing, p.Name)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("macro %q: missing required %s: %s",
			macro.Name, contract.OptionParam, strings.Join(missing, ", "))
	}
	return nil
}

// validateUnknownParams reports provided params not declared by any of the invoked
// macros. The check only applies when at least one invoked macro declares params.
func validateUnknownParams(invoked []*config.PlumberMacroConfig, provided []string) error {
	declared := map[string]bool{}
	anyDeclares := false
	for _, m := range invoked {
		for _, p := range m.Params {
			declared[p.Name] = true
			anyDeclares = true
		}
	}
	if !anyDeclares {
		return nil
	}
	var unknown []string
	for _, p := range provided {
		if !declared[p] {
			unknown = append(unknown, p)
		}
	}
	if len(unknown) == 0 {
		return nil
	}
	known := make([]string, 0, len(declared))
	for k := range declared {
		known = append(known, k)
	}
	sort.Strings(known)
	return fmt.Errorf("unknown %s: %s (declared: %s)",
		contract.OptionParam, strings.Join(unknown, ", "), strings.Join(known, ", "))
}

// earlyTemplateData is the data exposed to [[ ]] templates in macro content.
type earlyTemplateData struct {
	Params  map[string]any
	Source  *sourceAnnotationData
	Package sourcePackageData
	Type    any
}

// renderMacroContent renders macro content using the early [[ ]] delimiters. Content
// without early delimiters is returned unchanged.
func renderMacroContent(name, content string, data earlyTemplateData) (string, error) {
	if !strings.Contains(content, earlyLeftDelim) {
		return content, nil
	}
	tmpl, err := template.New(name).
		Delims(earlyLeftDelim, earlyRightDelim).
		Option("missingkey=error").
		Funcs(render.GenericFunctions()).
		Funcs(sprig.TxtFuncMap()).
		Parse(content)
	if err != nil {
		return "", fmt.Errorf("parsing content of macro %q: %w", name, err)
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		return "", fmt.Errorf("rendering content of macro %q: %w", name, err)
	}
	return buf.String(), nil
}
