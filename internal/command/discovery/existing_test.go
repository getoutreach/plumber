// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: Tests for existing container provider registration and provider matching.

package discovery_test

import (
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"testing"

	"gotest.tools/v3/assert"

	"github.com/getoutreach/plumber/internal/command/discovery"
	"github.com/getoutreach/plumber/internal/command/discovery/contract"
)

// typeCheck type checks the given sources (import path -> source) and returns the packages.
func typeCheck(t *testing.T, order []string, sources map[string]string) map[string]*types.Package {
	t.Helper()
	fset := token.NewFileSet()
	pkgs := map[string]*types.Package{}
	std := importer.Default()
	imp := importerFunc(func(path string) (*types.Package, error) {
		if p, ok := pkgs[path]; ok {
			return p, nil
		}
		return std.Import(path)
	})
	for _, path := range order {
		f, err := parser.ParseFile(fset, path+".go", sources[path], 0)
		assert.NilError(t, err)
		pkg, err := (&types.Config{Importer: imp}).Check(path, fset, []*ast.File{f}, nil)
		assert.NilError(t, err)
		pkgs[path] = pkg
	}
	return pkgs
}

type importerFunc func(path string) (*types.Package, error)

func (f importerFunc) Import(path string) (*types.Package, error) { return f(path) }

const (
	plumberSrc = `package plumber
type D[T any] struct{ v T }
type R[T any] struct{ v T }
type Container struct{}`

	databaseSrc = `package database
type Connection interface{ Close() error }
type Pool[C Connection] interface{ Reader() (C, error) }`

	storeSrc = `package store
type Conn struct{}
func (*Conn) Close() error { return nil }
type Pool interface{ Reader() (*Conn, error) }`

	initializerSrc = `package initializer
import (
	"github.com/getoutreach/plumber"
	"example.com/store"
)
type Database struct {
	Pool    plumber.D[store.Pool]
	Runner  plumber.R[int]
	ignored string
}
type Container struct {
	plumber.Container
	Database *Database
}`
)

func loadTestPackages(t *testing.T) map[string]*types.Package {
	return typeCheck(t,
		[]string{"github.com/getoutreach/plumber", "example.com/database", "example.com/store", "example.com/initializer"},
		map[string]string{
			"github.com/getoutreach/plumber": plumberSrc,
			"example.com/database":           databaseSrc,
			"example.com/store":              storeSrc,
			"example.com/initializer":        initializerSrc,
		})
}

func TestExistingContainerProviders(t *testing.T) {
	pkgs := loadTestPackages(t)

	providers := discovery.ExistingContainerProviders(pkgs["example.com/initializer"])
	got := make([]string, 0, len(providers))
	for _, p := range providers {
		got = append(got, fmt.Sprintf("%s.%s:%s", p.ContainerName, p.Provider.Name, p.Provider.Type.TypeInfo.Type))
	}
	assert.DeepEqual(t, got, []string{
		"Database.Pool:example.com/store.Pool",
		"Database.Runner:int",
	})
}

func TestMatchProvidersAssignableToGenericInterface(t *testing.T) {
	pkgs := loadTestPackages(t)

	providerMap := map[string]*contract.ProviderMapping{}
	for _, cp := range discovery.ExistingContainerProviders(pkgs["example.com/initializer"]) {
		assert.Assert(t, discovery.AddProvider(providerMap, cp))
	}
	// duplicates are ignored
	for _, cp := range discovery.ExistingContainerProviders(pkgs["example.com/initializer"]) {
		assert.Assert(t, !discovery.AddProvider(providerMap, cp))
	}

	// database.Pool[*store.Conn]
	genericPool := pkgs["example.com/database"].Scope().Lookup("Pool").Type()
	conn := types.NewPointer(pkgs["example.com/store"].Scope().Lookup("Conn").Type())
	param, err := types.Instantiate(nil, genericPool, []types.Type{conn}, true)
	assert.NilError(t, err)

	matched := discovery.MatchProviders(providerMap, param, "Pgsql", "UserRepository")
	assert.Equal(t, len(matched), 1)
	assert.Equal(t, matched[0].ContainerName, "Database")
	assert.Equal(t, matched[0].Provider.Name, "Pool")

	// the provider never depends on itself
	assert.Equal(t, len(discovery.MatchProviders(providerMap, param, "Database", "Pool")), 0)

	// empty interfaces and non-interface types are not matched by assignability
	assert.Equal(t, len(discovery.MatchProviders(providerMap, types.NewInterfaceType(nil, nil), "X", "Y")), 0)
	assert.Equal(t, len(discovery.MatchProviders(providerMap, types.Typ[types.String], "X", "Y")), 0)

	// exact matches are still resolved
	exact := discovery.MatchProviders(providerMap, types.Typ[types.Int], "X", "Y")
	assert.Equal(t, len(exact), 1)
	assert.Equal(t, exact[0].Provider.Name, "Runner")
}
