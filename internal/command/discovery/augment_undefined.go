// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: AST augmentation replacing discovery.Undefined sentinels, generated for dependencies
// that had no provider at that time, by the providers available now.

package discovery

import (
	"fmt"
	"go/ast"
	"go/types"

	"github.com/dave/dst"
	"github.com/dave/dst/decorator"
	"github.com/getoutreach/plumber/internal/astx"
	"github.com/getoutreach/plumber/internal/command/discovery/contract"
	"github.com/samber/lo"
)

// replaceUndefined replaces the discovery.Undefined[T]() arguments of the resolvers
// declared in the Define method by the providers able to satisfy T, exactly as a
// fresh generation would wire them (a single provider as `x.Instance()`, several as
// `discovery.OneOf(...)`). An argument without any matching provider is left as is, so
// the replacement can be repeated safely whenever providers are added.
//
// The type T is taken from the parameter of the discovered constructor when the
// resolver belongs to a discovered provider: it shares the type identities of the
// provider map, which is required to match interfaces. Otherwise T is read from the
// type information of pkg (when available) and only matches providers by exact type.
//
// It returns a description of every replaced argument.
func (a *Augmenter) replaceUndefined(
	pkg *decorator.Package,
	file *dst.File,
	containerName string,
	providers []*contract.Provider,
	providerMap map[string]*contract.ProviderMapping,
) []string {
	define := astx.FuncDeclaration(file, "Define")
	if define == nil {
		return nil
	}

	resolvers := astx.FindNodes(define, func(node dst.Node) (match, recurse bool) {
		return astx.MatchOnly(astx.IsFuncCallTo(node, "Resolver"))
	})

	var replaced []string
	for _, resolver := range resolvers {
		providerName := resolverProviderName(resolver.(*dst.CallExpr))
		provider, _ := lo.Find(providers, func(p *contract.Provider) bool { return p.Name == providerName })

		calls := astx.FindNodes(resolver, func(node dst.Node) (match, recurse bool) {
			_, ok := node.(*dst.CallExpr)
			return ok, true
		})
		for _, node := range calls {
			call := node.(*dst.CallExpr)
			for i, arg := range call.Args {
				undefined, ok := arg.(*dst.CallExpr)
				if !ok || !isUndefinedCall(undefined) {
					continue
				}
				paramType := constructorParameterType(provider, call, i)
				if paramType == nil {
					paramType = undefinedType(pkg, undefined)
				}
				if paramType == nil {
					continue
				}
				candidates := MatchProviders(providerMap, paramType, containerName, providerName)
				if len(candidates) == 0 {
					continue
				}

				replacement := candidatesArgument(candidates, containerName)
				if len(candidates) == 1 {
					// keep the layout of the replaced argument (OneOf lays itself out)
					*replacement.Decorations() = *undefined.Decorations()
				}
				call.Args[i] = replacement
				replaced = append(replaced, fmt.Sprintf("%s: %s -> %s", providerName, paramType.String(), providerRefs(candidates)))
			}
		}
	}
	return replaced
}

// providerRefs lists the providers as container.Name pairs.
func providerRefs(candidates []*contract.ContainerProvider) string {
	return lo.Reduce(candidates, func(acc string, c *contract.ContainerProvider, i int) string {
		if i > 0 {
			acc += ", "
		}
		return acc + c.ContainerName + "." + c.Provider.Name
	}, "")
}

// resolverProviderName returns NAME of a `c.NAME.Resolver(...)` call, or "" when the
// receiver does not have that shape.
func resolverProviderName(resolver *dst.CallExpr) string {
	sel, ok := resolver.Fun.(*dst.SelectorExpr)
	if !ok {
		return ""
	}
	field, ok := sel.X.(*dst.SelectorExpr)
	if !ok {
		return ""
	}
	return field.Sel.Name
}

// isUndefinedCall reports whether call is `discovery.Undefined[T]()`.
func isUndefinedCall(call *dst.CallExpr) bool {
	if len(call.Args) != 0 {
		return false
	}
	var fun dst.Expr
	switch f := call.Fun.(type) {
	case *dst.IndexExpr:
		fun = f.X
	case *dst.IndexListExpr:
		fun = f.X
	default:
		return false
	}
	switch f := fun.(type) {
	case *dst.Ident:
		// imported identifiers carry the import path of their package
		return f.Name == "Undefined" && f.Path == discoveryPackagePath
	case *dst.SelectorExpr:
		pkg, ok := f.X.(*dst.Ident)
		return ok && pkg.Name == "discovery" && f.Sel.Name == "Undefined"
	}
	return false
}

// constructorParameterType returns the type of the index-th parameter of the
// constructor of provider when call is the call of that constructor.
func constructorParameterType(provider *contract.Provider, call *dst.CallExpr, index int) types.Type {
	if provider == nil || provider.Constructor == nil {
		return nil
	}
	fn, ok := call.Fun.(*dst.Ident)
	if !ok || fn.Name != provider.Constructor.FunctionName {
		return nil
	}
	params := provider.Constructor.Parameters
	if index >= len(params) || params[index] == nil || params[index].TypeInfo == nil {
		return nil
	}
	return params[index].TypeInfo.Type
}

// undefinedType returns the type argument T of an `Undefined[T]()` call from the type
// information of pkg, or nil when it is not available.
func undefinedType(pkg *decorator.Package, call *dst.CallExpr) types.Type {
	if pkg == nil || pkg.Decorator == nil || pkg.TypesInfo == nil {
		return nil
	}
	var fun dst.Expr
	switch f := call.Fun.(type) {
	case *dst.IndexExpr:
		fun = f.X
	case *dst.IndexListExpr:
		fun = f.X
	}
	if sel, ok := fun.(*dst.SelectorExpr); ok {
		fun = sel.Sel
	}
	// An imported identifier (dst.Ident with a Path) maps to the qualified expression
	// pkg.Undefined, whose selector holds the instantiation.
	var ident *ast.Ident
	switch n := pkg.Decorator.Map.Ast.Nodes[fun].(type) {
	case *ast.Ident:
		ident = n
	case *ast.SelectorExpr:
		ident = n.Sel
	default:
		return nil
	}
	instance, ok := pkg.TypesInfo.Instances[ident]
	if !ok || instance.TypeArgs == nil || instance.TypeArgs.Len() != 1 {
		return nil
	}
	return instance.TypeArgs.At(0)
}
