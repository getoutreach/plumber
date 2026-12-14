// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: Discovery of providers already declared as plumber.D/plumber.R fields
// of (possibly hand-written) sub-containers of the root application container.

package discovery

import (
	"go/types"
	"sort"

	"github.com/getoutreach/plumber/internal/command/discovery/contract"
)

// Names used to recognise the root application container and plumber wrapper types.
const (
	// ApplicationContainerName is the name of the root application container struct.
	ApplicationContainerName = "Container"

	// plumberPackagePath is the import path of the plumber package declaring the dependency wrappers.
	plumberPackagePath = "github.com/getoutreach/plumber"
)

// plumberDependencyWrappers are the generic plumber types wrapping a dependency.
var plumberDependencyWrappers = map[string]bool{"D": true, "R": true}

// ExistingContainerProviders returns the providers already declared on the
// sub-containers of the root application container found in pkg.
//
// For each pointer field of the root Container struct (e.g. Database *Database),
// every plumber.D[T] / plumber.R[T] field of the referenced struct becomes a
// provider of type T owned by that sub-container. This allows constructors to be
// wired with dependencies defined by hand-written containers (e.g. a.Database.Pool).
func ExistingContainerProviders(pkg *types.Package) []*contract.ContainerProvider {
	if pkg == nil {
		return nil
	}
	root := namedStruct(pkg.Scope().Lookup(ApplicationContainerName))
	if root == nil {
		return nil
	}

	var providers []*contract.ContainerProvider
	for i := range root.NumFields() {
		containerField := root.Field(i)
		if containerField.Embedded() {
			continue
		}
		ptr, ok := containerField.Type().(*types.Pointer)
		if !ok {
			continue
		}
		named, ok := ptr.Elem().(*types.Named)
		if !ok {
			continue
		}
		sub := namedStruct(named.Obj())
		if sub == nil {
			continue
		}
		for j := range sub.NumFields() {
			field := sub.Field(j)
			depType, ok := PlumberDependencyType(field.Type())
			if !ok {
				continue
			}
			providers = append(providers, &contract.ContainerProvider{
				ContainerName: containerField.Name(),
				Provider: &contract.Provider{
					Name: field.Name(),
					Type: &contract.ParameterInfo{
						Name:     field.Name(),
						TypeName: depType.String(),
						TypeInfo: &contract.TypeInfo{Type: depType},
					},
				},
			})
		}
	}
	return providers
}

// PlumberDependencyType returns T when t is plumber.D[T] or plumber.R[T].
func PlumberDependencyType(t types.Type) (types.Type, bool) {
	named, ok := t.(*types.Named)
	if !ok {
		return nil, false
	}
	obj := named.Obj()
	if obj.Pkg() == nil || obj.Pkg().Path() != plumberPackagePath || !plumberDependencyWrappers[obj.Name()] {
		return nil, false
	}
	args := named.TypeArgs()
	if args == nil || args.Len() != 1 {
		return nil, false
	}
	return args.At(0), true
}

// namedStruct returns the struct underlying a type name object, or nil.
func namedStruct(obj types.Object) *types.Struct {
	tn, ok := obj.(*types.TypeName)
	if !ok {
		return nil
	}
	s, _ := tn.Type().Underlying().(*types.Struct)
	return s
}

// AddProvider registers a container provider in the provider map keyed by its
// type. It reports false when the same container already registers a provider
// with the same name.
func AddProvider(providerMap map[string]*contract.ProviderMapping, cp *contract.ContainerProvider) bool {
	typ := cp.Provider.Type.TypeInfo.Type
	key := typ.String()
	mapping, ok := providerMap[key]
	if !ok {
		mapping = &contract.ProviderMapping{Type: typ}
		providerMap[key] = mapping
	}
	for _, existing := range mapping.Providers {
		if existing.ContainerName == cp.ContainerName && existing.Provider.Name == cp.Provider.Name {
			return false
		}
	}
	mapping.Providers = append(mapping.Providers, cp)
	return true
}

// MatchProviders returns the providers able to satisfy a parameter of type param.
//
// Providers of exactly the same type win. Otherwise, when param is a non-empty
// interface, every provider whose type is assignable to it is returned (e.g. a
// smartstorex.Pool provider for a database.Pool[*smartstore.RouterConnection]
// parameter). The provider being constructed (selfContainer.selfName) is never
// returned, so decorators accepting the interface they implement do not depend
// on themselves.
func MatchProviders(
	providerMap map[string]*contract.ProviderMapping, param types.Type, selfContainer, selfName string,
) []*contract.ContainerProvider {
	notSelf := func(cps []*contract.ContainerProvider) []*contract.ContainerProvider {
		out := make([]*contract.ContainerProvider, 0, len(cps))
		for _, cp := range cps {
			if cp.ContainerName == selfContainer && cp.Provider.Name == selfName {
				continue
			}
			out = append(out, cp)
		}
		return out
	}

	if mapping, ok := providerMap[param.String()]; ok {
		if exact := notSelf(mapping.Providers); len(exact) > 0 {
			return exact
		}
	}

	iface, ok := param.Underlying().(*types.Interface)
	if !ok || iface.Empty() {
		return nil
	}

	keys := make([]string, 0, len(providerMap))
	for k := range providerMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var matched []*contract.ContainerProvider
	for _, k := range keys {
		mapping := providerMap[k]
		if mapping.Type == nil || !types.AssignableTo(mapping.Type, param) {
			continue
		}
		matched = append(matched, notSelf(mapping.Providers)...)
	}
	return matched
}
