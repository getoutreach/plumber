// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: Tests for ToTypeDefinition conversion of go/types to dst expressions.

package astx_test

import (
	"go/types"
	"testing"

	"github.com/dave/dst"
	"gotest.tools/v3/assert"

	"github.com/getoutreach/plumber/internal/astx"
)

func TestToTypeDefinitionGenericNamed(t *testing.T) {
	dbPkg := types.NewPackage("example.com/database", "database")
	connPkg := types.NewPackage("example.com/smartstore", "smartstore")

	// type Connection struct{}
	conn := types.NewNamed(types.NewTypeName(0, connPkg, "Connection", nil), types.NewStruct(nil, nil), nil)

	// type Pool[C any] struct{}
	tp := types.NewTypeParam(types.NewTypeName(0, dbPkg, "C", nil), types.Universe.Lookup("any").Type())
	pool := types.NewNamed(types.NewTypeName(0, dbPkg, "Pool", nil), types.NewStruct(nil, nil), nil)
	pool.SetTypeParams([]*types.TypeParam{tp})

	inst, err := types.Instantiate(nil, pool, []types.Type{types.NewPointer(conn)}, true)
	assert.NilError(t, err)

	expr, ok := astx.ToTypeDefinition(inst).(*dst.IndexExpr)
	assert.Assert(t, ok, "generic instantiation must keep its type argument")

	x := expr.X.(*dst.Ident)
	assert.Equal(t, x.Name, "Pool")
	assert.Equal(t, x.Path, "example.com/database")

	arg := expr.Index.(*dst.StarExpr).X.(*dst.Ident)
	assert.Equal(t, arg.Name, "Connection")
	assert.Equal(t, arg.Path, "example.com/smartstore")
}

func TestToTypeDefinitionUniverseNamed(t *testing.T) {
	expr, ok := astx.ToTypeDefinition(types.Universe.Lookup("error").Type()).(*dst.Ident)
	assert.Assert(t, ok)
	assert.Equal(t, expr.Name, "error")
	assert.Equal(t, expr.Path, "")
}

func TestToTypeDefinitionAlias(t *testing.T) {
	contractPkg := types.NewPackage("example.com/contract", "contract")
	convPkg := types.NewPackage("example.com/conv", "conv")
	target := types.NewNamed(types.NewTypeName(0, contractPkg, "ConversionContext", nil), types.NewStruct(nil, nil), nil)
	alias := types.NewAlias(types.NewTypeName(0, convPkg, "ConversionContext", nil), target)

	star, ok := astx.ToTypeDefinition(types.NewPointer(alias)).(*dst.StarExpr)
	assert.Assert(t, ok)
	ident := star.X.(*dst.Ident)
	assert.Equal(t, ident.Name, "ConversionContext")
	assert.Equal(t, ident.Path, "example.com/conv")
}
