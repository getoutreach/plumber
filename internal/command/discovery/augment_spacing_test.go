// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: Tests for spacing of statements appended to the Define method.

package discovery

import (
	"bytes"
	"strings"
	"testing"

	"github.com/dave/dst"
	"github.com/dave/dst/decorator"
	"gotest.tools/v3/assert"
)

func TestAppendSpaced(t *testing.T) {
	file, err := decorator.Parse("package p\n\nfunc Define() {\n\ta()\n}\n\nfunc gen() {\n\tb()\n\tc()\n}\n")
	assert.NilError(t, err)
	define := file.Decls[0].(*dst.FuncDecl)
	gen := file.Decls[1].(*dst.FuncDecl)
	define.Body.List = appendSpaced(define.Body.List, gen.Body.List...)
	file.Decls = file.Decls[:1]

	var buf bytes.Buffer
	assert.NilError(t, decorator.Fprint(&buf, file))
	assert.Assert(t, strings.Contains(buf.String(), "\ta()\n\n\tb()\n\n\tc()\n"), buf.String())

	// The first statement of an empty body gets no leading empty line.
	empty := &dst.BlockStmt{}
	stmt := &dst.ExprStmt{X: dst.NewIdent("x")}
	empty.List = appendSpaced(empty.List, stmt)
	assert.Equal(t, stmt.Decs.Before, dst.None)
}
