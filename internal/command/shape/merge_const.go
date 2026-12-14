// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file implements inplace merging of generated constant declarations
// into existing Go source files. A generated const group whose names are all missing is
// added as a single GenDecl (preserving iota numbering). When some names already exist the
// existing declarations are kept as written (only their doc comments are reconciled) and
// the missing constants are inserted into the existing blocks in template order. Positional
// groups (iota or implicit repetition) only accept missing constants appended after an
// identical existing prefix, so existing values never shift.

package shape

import (
	"go/token"

	"github.com/dave/dst"
	"github.com/getoutreach/plumber/internal/astx"
	"github.com/getoutreach/plumber/query/model"
	"github.com/samber/lo"
)

// mergeConst merges a generated constant declaration into the existing package and
// returns every file it modified.
//
//   - No declared name exists: the GenDecl is appended as a whole (with its Lparen/Rparen
//     and group doc) to the file selected by output (created when necessary).
//   - Some names exist: existing constants are never rewritten; their doc comments are
//     merged with the preserve-manual rule. Missing constants are inserted into the
//     existing block right after the nearest preceding generated constant that exists
//     (or before the next one), keeping the template order. A standalone `const X = ...`
//     receiving new entries is turned into a `const ( ... )` block.
//   - Positional groups (any value referencing iota, or a spec repeating the previous
//     expression implicitly) only receive missing constants appended at the end, and only
//     when the existing block declares exactly the generated prefix in the same order;
//     otherwise the missing constants are skipped so existing values never shift.
//
// Declarations annotated @overridden in the destination (the block or a single spec) are
// left untouched; no constant is inserted into an overridden block.
func mergeConst(
	pkg *model.Package, generated *dst.GenDecl, output string, importMap map[string]string,
) ([]*dst.File, error) {
	specs := lo.FilterMap(generated.Specs, func(s dst.Spec, _ int) (*dst.ValueSpec, bool) {
		vs, ok := s.(*dst.ValueSpec)
		return vs, ok && len(valueSpecNames(vs)) > 0
	})
	if len(specs) == 0 {
		return nil, nil
	}

	matches := make([]*valueSpecMatch, len(specs))
	known := make([]bool, len(specs))
	anyExisting := false
	for i, vs := range specs {
		matches[i], known[i] = findExistingConst(pkg, vs)
		anyExisting = anyExisting || known[i]
	}
	if !anyExisting {
		f, err := addConstDecl(pkg, generated, output, importMap)
		if f == nil {
			return nil, err
		}
		return []*dst.File{f}, err
	}

	var changed []*dst.File
	touch := func(f *dst.File) {
		if f != nil && !lo.Contains(changed, f) {
			changed = append(changed, f)
		}
	}

	mergeExistingConstDocs(generated, specs, matches, touch)

	if constGroupPositional(generated) {
		appendPositionalConsts(generated, specs, matches, known, importMap, touch)
	} else {
		insertIndependentConsts(generated, specs, matches, known, importMap, touch)
	}
	return changed, nil
}

// findExistingConst locates the existing declaration of any name declared by vs. The
// boolean reports whether the constant exists at all; the match is nil when it is only
// known through pkg.Consts (its syntax is not available).
func findExistingConst(pkg *model.Package, vs *dst.ValueSpec) (*valueSpecMatch, bool) {
	for _, name := range valueSpecNames(vs) {
		if m := findTopLevelValueSpec(pkg, token.CONST, name); m != nil {
			return m, true
		}
	}
	for _, name := range valueSpecNames(vs) {
		if _, found := lo.Find(pkg.Consts, func(c *model.PackageConst) bool { return c.Name == name }); found {
			return nil, true
		}
	}
	return nil, false
}

// addConstDecl appends the whole generated GenDecl to the output file.
func addConstDecl(pkg *model.Package, generated *dst.GenDecl, output string, importMap map[string]string) (*dst.File, error) {
	// Pick the destination file. Prefer the file dictated by the output
	// annotation (creating it if needed); fall back to the first existing file
	// in the package so legacy callers without an output configured still work.
	targetFile := findOrCreateOutputFile(pkg, output)
	if targetFile == nil && len(pkg.Package.Syntax) > 0 {
		targetFile = pkg.Package.Syntax[0]
	}
	if targetFile == nil {
		return nil, nil
	}

	for _, spec := range generated.Specs {
		if vs, ok := spec.(*dst.ValueSpec); ok {
			rewriteConstSpec(vs, importMap)
		}
	}

	// Preserve the grouping (Lparen/Rparen), the spec order and the group doc.
	newDecl := &dst.GenDecl{
		Tok:    token.CONST,
		Lparen: generated.Lparen,
		Rparen: generated.Rparen,
		Specs:  generated.Specs,
	}
	newDecl.Decs.Start = append(newDecl.Decs.Start, generated.Decs.Start...)
	newDecl.Decs.Before = dst.EmptyLine
	newDecl.Decs.After = dst.EmptyLine

	targetFile.Decls = append(targetFile.Decls, newDecl)
	return targetFile, nil
}

// rewriteConstSpec rewrites package-qualified identifiers of a spec's type and values
// into the canonical Ident.Path form expected by the restorer.
func rewriteConstSpec(vs *dst.ValueSpec, importMap map[string]string) {
	if vs.Type != nil {
		vs.Type = astx.RewriteExpr(vs.Type, importMap)
	}
	for i, v := range vs.Values {
		vs.Values[i] = astx.RewriteExpr(v, importMap)
	}
}

// generatedConstDoc returns the doc comment of a generated spec: on the spec for grouped
// declarations, on the GenDecl for a standalone `const X = ...`.
func generatedConstDoc(generated *dst.GenDecl, vs *dst.ValueSpec) dst.Decorations {
	if generated.Lparen {
		return vs.Decs.Start
	}
	return generated.Decs.Start
}

// mergeExistingConstDocs reconciles the doc comments of existing constants (and of the
// existing group holding the first one) with the generated ones.
func mergeExistingConstDocs(
	generated *dst.GenDecl, specs []*dst.ValueSpec, matches []*valueSpecMatch, touch func(*dst.File),
) {
	groupDocMerged := false
	for i, m := range matches {
		if m == nil || genDeclOverridden(m.Decl, m.Spec.Decs.Start) {
			continue
		}
		target := &m.Spec.Decs.Start
		if !m.Decl.Lparen {
			target = &m.Decl.Decs.Start
		}
		if mergeDocComment(target, generatedConstDoc(generated, specs[i])) {
			touch(m.File)
		}
		// The generated group doc goes onto the existing group of the first match.
		if !groupDocMerged && generated.Lparen && m.Decl.Lparen {
			groupDocMerged = true
			if mergeDocComment(&m.Decl.Decs.Start, generated.Decs.Start) {
				touch(m.File)
			}
		}
	}
}

// constGroupPositional reports whether the values of a const group depend on the
// position of its specs: a value references iota, or a spec without values repeats the
// previous expression.
func constGroupPositional(gd *dst.GenDecl) bool {
	positional := false
	for _, spec := range gd.Specs {
		vs, ok := spec.(*dst.ValueSpec)
		if !ok {
			continue
		}
		if len(vs.Values) == 0 {
			return true
		}
		for _, v := range vs.Values {
			dst.Inspect(v, func(n dst.Node) bool {
				if id, ok := n.(*dst.Ident); ok && id.Name == "iota" && id.Path == "" {
					positional = true
				}
				return !positional
			})
		}
	}
	return positional
}

// newConstSpec prepares a generated spec for insertion into an existing block.
func newConstSpec(generated *dst.GenDecl, vs *dst.ValueSpec, importMap map[string]string) *dst.ValueSpec {
	spec := dst.Clone(vs).(*dst.ValueSpec)
	spec.Decs.Start = append(dst.Decorations(nil), generatedConstDoc(generated, vs)...)
	spec.Decs.Before = dst.NewLine
	spec.Decs.After = dst.NewLine
	rewriteConstSpec(spec, importMap)
	return spec
}

// ensureConstGroup turns a standalone `const X = ...` into a `const ( ... )` block so it
// can receive more specs. The doc comment stays on the GenDecl.
func ensureConstGroup(gd *dst.GenDecl) {
	if gd.Lparen {
		return
	}
	gd.Lparen = true
	gd.Rparen = true
	for _, s := range gd.Specs {
		if vs, ok := s.(*dst.ValueSpec); ok {
			vs.Decs.Before = dst.NewLine
			vs.Decs.After = dst.NewLine
		}
	}
}

// insertConstSpec inserts spec into gd at index idx.
func insertConstSpec(gd *dst.GenDecl, idx int, spec *dst.ValueSpec) {
	ensureConstGroup(gd)
	gd.Specs = append(gd.Specs, nil)
	copy(gd.Specs[idx+1:], gd.Specs[idx:])
	gd.Specs[idx] = spec
}

// specIndex returns the index of spec within gd, or -1.
func specIndex(gd *dst.GenDecl, spec dst.Spec) int {
	return lo.IndexOf(gd.Specs, spec)
}

// insertIndependentConsts inserts every missing constant of a non-positional group next
// to its nearest existing generated neighbour, keeping the template order.
func insertIndependentConsts(
	generated *dst.GenDecl, specs []*dst.ValueSpec, matches []*valueSpecMatch, known []bool,
	importMap map[string]string, touch func(*dst.File),
) {
	// anchor is the spec after which the next missing constant is inserted.
	var anchor *valueSpecMatch
	for i, vs := range specs {
		if known[i] {
			anchor = matches[i] // nil when only known through pkg.Consts
			continue
		}

		target := anchor
		before := false
		if target == nil {
			// No preceding existing constant: insert before the next one.
			for j := i + 1; j < len(specs); j++ {
				if matches[j] != nil {
					target, before = matches[j], true
					break
				}
			}
		}
		if target == nil || genDeclOverridden(target.Decl, nil) {
			continue
		}

		idx := specIndex(target.Decl, target.Spec)
		if idx < 0 {
			continue
		}
		if !before {
			idx++
		}
		spec := newConstSpec(generated, vs, importMap)
		insertConstSpec(target.Decl, idx, spec)
		touch(target.File)
		anchor = &valueSpecMatch{File: target.File, Decl: target.Decl, Spec: spec}
	}
}

// appendPositionalConsts appends the missing trailing constants of a positional group
// (iota / implicit repetition) to the existing block, but only when that block declares
// exactly the leading generated constants in the same order, so the values of existing
// constants never shift.
func appendPositionalConsts(
	generated *dst.GenDecl, specs []*dst.ValueSpec, matches []*valueSpecMatch, known []bool,
	importMap map[string]string, touch func(*dst.File),
) {
	prefix := 0
	for prefix < len(specs) && known[prefix] {
		prefix++
	}
	if prefix == 0 || prefix == len(specs) {
		return
	}
	// Every constant after the prefix must be missing.
	for i := prefix; i < len(specs); i++ {
		if known[i] {
			return
		}
	}
	gd := matches[0]
	if gd == nil || genDeclOverridden(gd.Decl, nil) || len(gd.Decl.Specs) != prefix {
		return
	}
	for i := 0; i < prefix; i++ {
		m := matches[i]
		if m == nil || m.Decl != gd.Decl || specIndex(gd.Decl, m.Spec) != i || !sameNames(m.Spec, specs[i]) {
			return
		}
	}

	for i := prefix; i < len(specs); i++ {
		insertConstSpec(gd.Decl, len(gd.Decl.Specs), newConstSpec(generated, specs[i], importMap))
	}
	touch(gd.File)
}
