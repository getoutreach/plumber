// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: Tests for replacing discovery.Undefined sentinels by providers available later.

package discovery_test

import (
	"go/types"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/getoutreach/plumber/internal/astx"
	"github.com/getoutreach/plumber/internal/command/discovery"
	"github.com/getoutreach/plumber/internal/command/discovery/contract"
	"gotest.tools/v3/assert"
)

const undefinedContainerSource = `package %s

import (
	"github.com/getoutreach/plumber"
	"github.com/getoutreach/plumber/discovery"
)

type Database struct {
	Pool plumber.D[*Pool]
	DSN  plumber.D[string]
}

type Pool struct{}

func NewPool(dsn string) *Pool { return &Pool{} }

func NewDSN(dsn string) string { return dsn }

func Undefined[T any]() T { var zero T; return zero }

func (c *Database) Define() {
	c.Pool.Resolver(func(r *plumber.Resolution[*Pool]) {
		r.Require().Then(func() {
			r.Resolve(NewPool(discovery.Undefined[string]()))
		})
	})

	c.DSN.Resolver(func(r *plumber.Resolution[string]) {
		r.Require().Then(func() {
			r.Resolve(NewDSN(discovery.Undefined[string]()))
		})
	})

	c.Other.Resolver(func(r *plumber.Resolution[string]) {
		r.Require().Then(func() {
			r.Resolve(NewOther(Undefined[string]()))
		})
	})
}
`

// stringProvider builds a provider of type string constructed by constructor(string).
func stringProvider(name, constructor string) *contract.Provider {
	str := &contract.ParameterInfo{Name: "dsn", TypeName: "string", TypeInfo: &contract.TypeInfo{Type: types.Typ[types.String]}}
	return &contract.Provider{
		Name: name,
		Type: str,
		Constructor: &contract.ConstructorInfo{
			FunctionName: constructor,
			Parameters:   contract.Parameters{str},
			ReturnType:   str,
		},
	}
}

func poolProvider() *contract.Provider {
	str := &contract.ParameterInfo{Name: "dsn", TypeName: "string", TypeInfo: &contract.TypeInfo{Type: types.Typ[types.String]}}
	// Pool provides an int, so it never satisfies a string parameter.
	provided := &contract.ParameterInfo{Name: "pool", TypeName: "int", TypeInfo: &contract.TypeInfo{Type: types.Typ[types.Int]}}
	return &contract.Provider{
		Name:        "Pool",
		Type:        provided,
		Constructor: &contract.ConstructorInfo{FunctionName: "NewPool", Parameters: contract.Parameters{str}},
	}
}

// augmentUndefined writes the container source, runs the augmentation of the Database
// container and returns the resulting file with the augmentation result.
func augmentUndefined(
	t *testing.T, name string, providers []*contract.Provider, extra ...*contract.ContainerProvider,
) (string, *discovery.AugmentResult) {
	t.Helper()
	dir := testFixtureDir(t, name)
	path := filepath.Join(dir, "database.go")
	src := strings.Replace(undefinedContainerSource, "%s", name, 1)
	assert.NilError(t, os.WriteFile(path, []byte(src), 0o600))

	providerMap := map[string]*contract.ProviderMapping{}
	for _, p := range providers {
		discovery.AddProvider(providerMap, &contract.ContainerProvider{ContainerName: "Database", Provider: p})
	}
	for _, cp := range extra {
		discovery.AddProvider(providerMap, cp)
	}

	return runAugment(t, path, providers, providerMap)
}

func runAugment(
	t *testing.T, path string, providers []*contract.Provider, providerMap map[string]*contract.ProviderMapping,
) (string, *discovery.AugmentResult) {
	t.Helper()
	parser, err := discovery.NewASTParserWithOptions([]string{path}, astx.WithTolerateErrorsInDirs(filepath.Dir(path)))
	assert.NilError(t, err)
	file, pkg, dec := parser.GetFileAndDecorator(path)
	assert.Assert(t, file != nil)

	result, err := discovery.NewAugmenter().AugmentContainerStruct(pkg, path, "Database", providers, file, dec, providerMap)
	assert.NilError(t, err)

	out, err := os.ReadFile(path)
	assert.NilError(t, err)
	return string(out), result
}

func configProvider(name string) *contract.ContainerProvider {
	str := &contract.ParameterInfo{Name: name, TypeName: "string", TypeInfo: &contract.TypeInfo{Type: types.Typ[types.String]}}
	return &contract.ContainerProvider{
		ContainerName: "Config",
		Provider:      &contract.Provider{Name: name, Type: str},
	}
}

func TestReplaceUndefinedSingleProvider(t *testing.T) {
	// Pool is a discovered provider (type from its constructor). The DSN resolver is not
	// known to the discovery (hand-written): the type is read from the type information.
	out, result := augmentUndefined(t, "undefined_single",
		[]*contract.Provider{poolProvider()}, configProvider("ConnectionString"))

	assert.Assert(t, strings.Contains(out, "NewPool(a.Config.ConnectionString.Instance())"), out)
	assert.Assert(t, strings.Contains(out, "&a.Config.ConnectionString"), "dependency must be required:\n"+out)
	assert.Equal(t, len(result.Resolved), 2, "Pool and DSN resolvers are resolved: %v", result.Resolved)
	assert.Assert(t, strings.Contains(result.Resolved[0], "Pool: string -> Config.ConnectionString"), result.Resolved[0])
	assert.Assert(t, strings.Contains(out, "NewDSN(a.Config.ConnectionString.Instance())"), out)

	// the foreign Undefined function (no discovery package) is left as is
	assert.Assert(t, strings.Contains(out, "NewOther(Undefined[string]())"), out)
	assert.Assert(t, !strings.Contains(out, "discovery.Undefined"), out)
}

func TestReplaceUndefinedIsIdempotent(t *testing.T) {
	providers := []*contract.Provider{poolProvider()}
	first, _ := augmentUndefined(t, "undefined_idempotent", providers, configProvider("ConnectionString"))

	providerMap := map[string]*contract.ProviderMapping{}
	discovery.AddProvider(providerMap, configProvider("ConnectionString"))
	path := filepath.Join(testFixtureDir(t, "undefined_idempotent"), "database.go")
	second, result := runAugment(t, path, providers, providerMap)

	assert.Equal(t, len(result.Resolved), 0, "%v", result.Resolved)
	assert.Equal(t, second, first)
}

func TestReplaceUndefinedSeveralProvidersGiveOneOf(t *testing.T) {
	out, result := augmentUndefined(t, "undefined_oneof",
		[]*contract.Provider{poolProvider()}, configProvider("Primary"), configProvider("Replica"))

	assert.Assert(t, strings.Contains(out, "discovery.OneOf("), out)
	assert.Assert(t, strings.Contains(out, "a.Config.Primary.Instance()"), out)
	assert.Assert(t, strings.Contains(out, "a.Config.Replica.Instance()"), out)
	assert.Equal(t, len(result.Resolved), 2, "Pool and the hand-written DSN resolver: %v", result.Resolved)
}

func TestReplaceUndefinedNoProviderKeepsSentinel(t *testing.T) {
	out, result := augmentUndefined(t, "undefined_none", []*contract.Provider{poolProvider()})

	assert.Equal(t, len(result.Resolved), 0, "%v", result.Resolved)
	assert.Assert(t, strings.Contains(out, "NewPool(discovery.Undefined[string]())"), out)
}

func TestReplaceUndefinedNeverWiresProviderIntoItself(t *testing.T) {
	// DSN is the only provider of string: its own resolver must keep the sentinel,
	// while the Pool resolver is wired to it.
	out, result := augmentUndefined(t, "undefined_self",
		[]*contract.Provider{poolProvider(), stringProvider("DSN", "NewDSN")})

	assert.Assert(t, strings.Contains(out, "NewPool(c.DSN.Instance())"), out)
	assert.Assert(t, strings.Contains(out, "NewDSN(discovery.Undefined[string]())"), out)
	assert.Equal(t, len(result.Resolved), 1, "%v", result.Resolved)
}
